//! `std/deploy.docker`: `mallops serve` in a detached container (store mounted read-only).
//!
//! Ownership: every container carries the label `mallops.deploy=<blake3(state_dir)>`; a container
//! is only ever removed after `docker inspect` shows that label, so a foreign container that
//! happens to have our name is refused, never deleted.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context, Error, Inputs,
    Port, Stage,
};
use serde_json::Value;

use super::{
    Common, Launcher, Probe, Record, Resolved, Transport, bracket, grpc_probe, health, http_ready,
    outcome, preflight, prepare, probe_addr, read_record, state_file, wait_ready, write_record,
};

const LABEL: &str = "mallops.deploy";
const POLL: Duration = Duration::from_millis(300);
/// gRPC health service of `mallops serve`; ownership of the port is proven by the container label.
const GRPC_SERVICE: &str = "mallops.v1.Predictor";
/// Port the server listens on inside the container.
const INNER_PORT: u16 = 8080;
/// Pipeline mounted into the container: only `serve <id>` is run against it.
const PIPELINE: &str = "version: 1\nname: deploy\nstore: { kind: local, path: /store }\nblocks:\n  n: { use: core/noop }\n";

pub(super) struct DeployDocker {
    spec: BlockSpec,
    launcher: Launcher,
}

impl DeployDocker {
    pub(super) fn new(launcher: Launcher) -> Self {
        let spec = BlockSpec::new("std/deploy.docker", "0.2.0", Stage::Deploy)
            .with_input(Port::new("package", ArtifactKind::Package))
            .with_output(Port::new("deployment", ArtifactKind::Blob).with_format("json"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(config_schema());
        Self { spec, launcher }
    }
}

/// Schema of [`Common`] with `image` required.
#[cfg(feature = "schema")]
fn config_schema() -> Value {
    let mut schema = crate::schema_of::<Common>();
    let Some(image) = schema["properties"]["image"].as_object_mut() else {
        panic!("no `image` in the deploy schema");
    };
    image.insert("type".into(), "string".into());
    image.insert("minLength".into(), 1.into());
    let Some(required) = schema["required"].as_array_mut() else {
        panic!("no `required` in the deploy schema");
    };
    required.push("image".into());
    schema
}

impl Block for DeployDocker {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        let c = Common::parse(config)?;
        if c.image.as_deref().is_none_or(str::is_empty) {
            return Err(Error::Config("`image` is required".into()));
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
            self.validate_config(ctx.config())?;
            let state_dir = preflight(&self.launcher, &cfg, ctx, "std/deploy.docker")?;
            let package = inputs.get("package")?;
            let resolved = prepare(&self.launcher, &cfg, package, ctx, true).await?;
            outcome(&deploy(&self.launcher, state_dir, &cfg, &resolved, ctx).await?)
        })
    }
}

/// Ownership label value of the deployments kept in `state_dir`.
fn owner_label(state_dir: &Path) -> String {
    blake3::hash(state_dir.to_string_lossy().as_bytes())
        .to_hex()
        .to_string()
}

/// `mallops-<name>-<first 8 hex of the label>`.
fn container_name(name: &str, label: &str) -> String {
    format!("mallops-{name}-{}", &label[..8])
}

/// Everything `docker run` needs, resolved.
struct RunSpec<'a> {
    cfg: &'a Common,
    resolved: &'a Resolved,
    image: &'a str,
    container: &'a str,
    label: &'a str,
    store_dir: &'a Path,
    pipeline: &'a Path,
    mallops_bin: Option<&'a Path>,
}

/// argv of `docker run` (without the program).
fn run_args(s: &RunSpec<'_>) -> Result<Vec<String>, Error> {
    let c = s.cfg;
    for p in [Some(s.store_dir), Some(s.pipeline), s.mallops_bin]
        .into_iter()
        .flatten()
    {
        if p.to_string_lossy().contains(',') {
            return Err(Error::Config(format!(
                "path `{}` contains a comma, which `docker --mount` cannot take",
                p.display()
            )));
        }
    }
    let host = bracket(&c.host);
    let mount =
        |src: &Path, dst: &str| format!("type=bind,src={},dst={dst},readonly", src.display());
    let mut a: Vec<String> = [
        "run",
        "-d",
        "--name",
        s.container,
        "--label",
        &format!("{LABEL}={}", s.label),
        "-p",
        &format!("{host}:{}:{INNER_PORT}", c.port),
        "--mount",
        &mount(s.store_dir, "/store"),
        "--mount",
        &mount(s.pipeline, "/deploy/mallops.yaml"),
    ]
    .map(String::from)
    .into();
    if let Some(bin) = s.mallops_bin {
        a.extend(["--mount".into(), mount(bin, "/usr/local/bin/mallops")]);
    }
    for name in &s.resolved.env {
        // No value: docker reads it from our environment.
        a.extend(["-e".into(), name.clone()]);
    }
    let mut secrets: BTreeSet<&str> = s.resolved.secrets.iter().map(String::as_str).collect();
    if let Some(n) = c.auth_token_secret.as_deref() {
        secrets.insert(n);
    }
    for n in secrets {
        // No value: docker reads it from our environment.
        a.extend(["-e".into(), format!("MALLOPS_SECRET_{n}")]);
    }
    a.extend(
        [
            s.image,
            "mallops",
            "-f",
            "/deploy/mallops.yaml",
            "serve",
            &s.resolved.package,
            "--host",
            "0.0.0.0",
            "--port",
            &INNER_PORT.to_string(),
        ]
        .map(String::from),
    );
    if !s.resolved.is_graph {
        // Always explicit for 0.2 packages: the probe must match, whatever `serve.transport` says.
        a.extend(["--transport".into(), s.resolved.transport.as_str().into()]);
    }
    if c.trust_unsafe_flavors {
        a.push("--trust-unsafe-flavors".into());
    }
    if c.trust_package_io {
        a.push("--trust-package-io".into());
    }
    if let Some(n) = &c.auth_token_secret {
        a.extend(["--auth-token-secret".into(), n.clone()]);
    }
    Ok(a)
}

/// Runs `docker args…`: `(success, stdout, stderr)`.
async fn docker(
    args: impl IntoIterator<Item: AsRef<std::ffi::OsStr>>,
) -> Result<(bool, String, String), Error> {
    let out = tokio::process::Command::new("docker")
        .args(args)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| Error::Runtime(format!("cannot run `docker`: {e}")))?;
    Ok((
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).trim().to_owned(),
        String::from_utf8_lossy(&out.stderr).trim().to_owned(),
    ))
}

/// Splits the output of the `inspect` format (`<running> <label>`, the label may be empty and
/// the output trimmed) into `(label, running)`.
fn parse_inspect(out: &str) -> (&str, bool) {
    let (running, label) = out.split_once(' ').unwrap_or((out, ""));
    (label, running == "true")
}

/// Whether a container carrying `found` as ownership label is ours (`expected`).
fn is_ours(found: &str, expected: &str) -> bool {
    !found.is_empty() && found == expected
}

/// Ownership label and running state of `container`; `None` if it does not exist.
async fn inspect(container: &str) -> Result<Option<(String, bool)>, Error> {
    let fmt = format!("{{{{.State.Running}}}} {{{{index .Config.Labels \"{LABEL}\"}}}}");
    let (ok, out, err) =
        docker(["inspect", "--type=container", "--format", &fmt, container]).await?;
    if !ok {
        return if err.contains("No such container") {
            Ok(None)
        } else {
            Err(Error::Runtime(format!("docker inspect {container}: {err}")))
        };
    }
    let (label, running) = parse_inspect(&out);
    Ok(Some((label.to_owned(), running)))
}

/// `docker rm -f` of `container` if it is ours; absent is fine, foreign is refused.
async fn remove_owned(container: &str, label: &str) -> Result<bool, Error> {
    match inspect(container).await? {
        None => Ok(false),
        Some((l, _)) if is_ours(&l, label) => {
            let (ok, _, err) = docker(["rm", "-f", container]).await?;
            if ok {
                Ok(true)
            } else {
                Err(Error::Runtime(format!("docker rm {container}: {err}")))
            }
        }
        Some(_) => Err(Error::Runtime(format!(
            "container `{container}` exists but was not created by this deployment: not removed"
        ))),
    }
}

async fn deploy(
    l: &Launcher,
    state_dir: &Path,
    cfg: &Common,
    resolved: &Resolved,
    ctx: &Context,
) -> Result<Record, Error> {
    let package = resolved.package.as_str();
    let transport = resolved.transport;
    let image = cfg.image.as_deref().unwrap_or_default();
    let label = owner_label(state_dir);
    let container = container_name(&cfg.name, &label);
    let probe = probe_addr(&cfg.host, cfg.port);
    let want = cfg.record("docker", package, transport);
    let store_dir = l
        .store_dir
        .as_deref()
        .ok_or_else(|| Error::Config("std/deploy.docker needs `store: { kind: local }`".into()))?;
    let pipeline = state_file(state_dir, &cfg.name, "pipeline.yaml");
    let bin: Option<PathBuf> = cfg
        .mallops_bin
        .as_deref()
        .map(std::path::absolute)
        .transpose()
        .map_err(|e| Error::Config(format!("`mallops_bin`: {e}")))?;
    // Built before stopping the old server so an invalid mount path never takes it down.
    let args = run_args(&RunSpec {
        cfg,
        resolved,
        image,
        container: &container,
        label: &label,
        store_dir,
        pipeline: &pipeline,
        mallops_bin: bin.as_deref(),
    })?;

    if let Some(old) = read_record(state_dir, &cfg.name)? {
        let same = old.same_config(&want)
            && matches!(inspect(&container).await?, Some((l, true)) if l == label)
            && ready(transport, &probe, package).await;
        if same {
            return Ok(old);
        }
        // Whatever the old target was; removes the record, so a failed start leaves none.
        super::stop(state_dir, &cfg.name).await?;
    }
    // A leftover of a failed earlier start (no record) is cleaned, a foreign one refused.
    remove_owned(&container, &label).await?;

    std::fs::create_dir_all(state_dir)
        .map_err(|e| Error::Runtime(format!("{}: {e}", state_dir.display())))?;
    std::fs::write(&pipeline, PIPELINE)
        .map_err(|e| Error::Runtime(format!("{}: {e}", pipeline.display())))?;
    let (ok, _, err) = docker(&args).await?;
    if !ok {
        // `docker run` may have created the container before failing (e.g. port in use).
        let _ = remove_owned(&container, &label).await;
        return Err(Error::Runtime(format!("docker run: {err}")));
    }

    let outcome = wait_ready(ctx, cfg.ready_timeout_secs, POLL, || {
        Box::pin(async {
            if !matches!(inspect(&container).await?, Some((_, true))) {
                return Err(Error::Runtime("container exited".into()));
            }
            // Not ready whatever else answers: docker's port proxy accepts before the server does.
            Ok(ready(transport, &probe, package).await)
        })
    })
    .await;
    if let Err(e) = outcome {
        let logs = docker(["logs", "--tail", "20", &container]).await;
        let _ = remove_owned(&container, &label).await;
        if matches!(e, Error::Cancelled) {
            return Err(e);
        }
        let logs = logs
            .map(|(_, o, e)| format!("{o}\n{e}"))
            .unwrap_or_default();
        return Err(Error::Runtime(format!(
            "{e}\ncontainer log:\n{}",
            logs.trim()
        )));
    }

    let record = Record {
        container: Some(container.clone()),
        ..want
    };
    if let Err(e) = write_record(state_dir, &record) {
        let _ = remove_owned(&container, &label).await;
        return Err(e);
    }
    Ok(record)
}

/// Whether the server at `addr` is ready (HTTP: serving `package`; gRPC: SERVING).
async fn ready(transport: Transport, addr: &str, package: &str) -> bool {
    match transport {
        Transport::Http => http_ready(addr, package).await,
        Transport::Grpc => {
            grpc_probe(addr, GRPC_SERVICE, None).await == (Probe::Ours { ready: true })
        }
    }
}

/// Whether an `inspect` result (`(label, running)`) is a running container of `label`.
fn up(state: Option<(String, bool)>, label: &str) -> bool {
    matches!(state, Some((l, true)) if is_ours(&l, label))
}

/// Whether the container of `record` exists, runs and is owned by `state_dir`.
pub(super) async fn is_running(record: &Record, state_dir: &Path) -> bool {
    let Some(container) = record.container.as_deref() else {
        return false;
    };
    up(
        inspect(container).await.ok().flatten(),
        &owner_label(state_dir),
    )
}

/// Whether `addr` is, now, confirmed to be the HTTP server of `record`: the container is ours and
/// runs, and `/health` shows its package (or none yet). The port alone proves nothing, and the pid
/// there is the one inside the container.
pub(super) async fn confirmed(record: &Record, state_dir: &Path, addr: &str) -> bool {
    // `docker inspect` has no limit of its own.
    let running = tokio::time::timeout(Duration::from_secs(5), is_running(record, state_dir));
    matches!(running.await, Ok(true))
        && health(addr)
            .await
            .is_some_and(|h| serves(&h, &record.package))
}

/// Whether the `/health` answer `h` shows `package`, or none yet.
fn serves(h: &serde_json::Value, package: &str) -> bool {
    h.get("package")
        .is_some_and(|p| p.is_null() || p == package)
}

/// Removes the container of `record` if it is owned by `state_dir`; see [`super::stop`].
pub(super) async fn stop(record: &Record, state_dir: &Path) -> Result<String, Error> {
    let name = &record.name;
    let container = record
        .container
        .as_deref()
        .ok_or_else(|| Error::Runtime(format!("record of `{name}` has no container")))?;
    let removed = remove_owned(container, &owner_label(state_dir)).await?;
    Ok(if removed {
        format!("{name}: stopped (container {container})")
    } else {
        format!("{name}: container {container} not found (record removed)")
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn up_needs_an_existing_running_owned_container() {
        let c = |l: &str, r| Some((l.to_owned(), r));
        assert!(!super::up(None, "L"));
        assert!(!super::up(c("L", false), "L"));
        assert!(!super::up(c("other", true), "L"));
        assert!(!super::up(c("", true), ""));
        assert!(super::up(c("L", true), "L"));
    }

    use super::*;

    #[test]
    fn health_must_show_the_package_or_none_yet() {
        let h = |v| serves(&v, "P");
        assert!(h(serde_json::json!({"package": "P"})));
        assert!(h(serde_json::json!({"package": null})));
        assert!(!h(serde_json::json!({"package": "Q"})));
        assert!(!h(serde_json::json!({"status": "ok"})));
    }

    fn cfg() -> Common {
        serde_json::from_value(serde_json::json!({
            "name": "api", "host": "0.0.0.0", "port": 9000, "image": "img:1",
            "auth_token_secret": "TOK", "trust_unsafe_flavors": true
        }))
        .unwrap()
    }

    #[test]
    fn inspect_output_and_ownership() {
        assert_eq!(parse_inspect("true abc"), ("abc", true));
        assert_eq!(parse_inspect("false abc"), ("abc", false));
        // A container without our label: the trimmed output has no space.
        assert_eq!(parse_inspect("true"), ("", true));
        let label = owner_label(Path::new("/a"));
        assert!(is_ours(&label, &label));
        assert!(!is_ours("other", &label));
        assert!(!is_ours("", &label));
    }

    #[test]
    fn label_name_and_argv() {
        let label = owner_label(Path::new("/a/.mallops-deploy"));
        assert_eq!(label.len(), 64);
        assert_ne!(label, owner_label(Path::new("/b/.mallops-deploy")));
        let container = container_name("api", &label);
        assert_eq!(container, format!("mallops-api-{}", &label[..8]));

        let c = cfg();
        let http_res = Resolved {
            package: "PKG".into(),
            transport: Transport::Http,
            is_graph: false,
            env: BTreeSet::new(),
            secrets: BTreeSet::new(),
        };
        let spec = |resolved, bin| RunSpec {
            cfg: &c,
            resolved,
            image: "img:1",
            container: &container,
            label: &label,
            store_dir: Path::new("/s"),
            pipeline: Path::new("/p.yaml"),
            mallops_bin: bin,
        };
        let a = run_args(&spec(&http_res, Some(Path::new("/bin/mallops")))).unwrap();
        let joined = a.join(" ");
        assert!(joined.starts_with(&format!(
            "run -d --name {container} --label mallops.deploy={label} -p 0.0.0.0:9000:8080 "
        )));
        assert!(joined.contains("--mount type=bind,src=/s,dst=/store,readonly"));
        assert!(joined.contains("dst=/usr/local/bin/mallops,readonly"));
        // The secret travels by name only, never by value.
        assert!(joined.contains("-e MALLOPS_SECRET_TOK img:1 mallops -f /deploy/mallops.yaml serve PKG --host 0.0.0.0 --port 8080 --transport http --trust-unsafe-flavors --auth-token-secret TOK"));
        assert!(
            !run_args(&spec(&http_res, None))
                .unwrap()
                .join(" ")
                .contains("/usr/local/bin")
        );

        let grpc_res = Resolved {
            transport: Transport::Grpc,
            ..http_res.clone()
        };
        let a = run_args(&spec(&grpc_res, None)).unwrap();
        assert!(a.join(" ").contains("--transport grpc"));

        // Graph package: no `--transport`, env & secrets by name only, `--trust-package-io`.
        let graph_cfg = Common {
            trust_package_io: true,
            ..cfg()
        };
        let graph_res = Resolved {
            package: "PKG".into(),
            transport: Transport::Http,
            is_graph: true,
            env: BTreeSet::from(["BROKER_URL".into(), "LANG".into()]),
            secrets: BTreeSet::from(["API_KEY".into(), "TOK".into()]),
        };
        let a = run_args(&RunSpec {
            cfg: &graph_cfg,
            ..spec(&graph_res, None)
        })
        .unwrap();
        let joined = a.join(" ");
        assert!(!joined.contains("--transport"), "{joined}");
        assert!(
            joined.contains(
                "-e BROKER_URL -e LANG -e MALLOPS_SECRET_API_KEY -e MALLOPS_SECRET_TOK img:1 \
                 mallops -f /deploy/mallops.yaml serve PKG --host 0.0.0.0 --port 8080 \
                 --trust-unsafe-flavors --trust-package-io --auth-token-secret TOK"
            ),
            "{joined}"
        );
        // `TOK` is in both `auth_token_secret` and `resolved.secrets`: forwarded once.
        assert_eq!(joined.matches("MALLOPS_SECRET_TOK").count(), 1, "{joined}");

        let bad = RunSpec {
            store_dir: Path::new("/a,b"),
            ..spec(&grpc_res, None)
        };
        assert!(run_args(&bad).is_err());
    }

    #[tokio::test]
    async fn bad_mount_path_fails_before_stopping_old_deployment() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        std::fs::create_dir(&store).unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir(&state).unwrap();
        let old = r#"{"target":"local","name":"api","package":"OLD","endpoint":"http://127.0.0.1:1","pid":999999}"#;
        std::fs::write(state_file(&state, "api", "json"), old).unwrap();

        let l = Launcher::new("p".into(), vec![], Some(state.clone()), Some(store));
        let mut c = cfg();
        c.mallops_bin = Some("/a,b/mallops".into());
        let resolved = Resolved {
            package: "NEW".into(),
            transport: Transport::Http,
            is_graph: true,
            env: BTreeSet::new(),
            secrets: BTreeSet::new(),
        };
        let e = deploy(
            &l,
            &state,
            &c,
            &resolved,
            &super::super::tests::context(dir.path()),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("contains a comma"), "{e}");
        // Old record is still intact: `stop` was never called.
        assert_eq!(read_record(&state, "api").unwrap().unwrap().package, "OLD");
    }
}
