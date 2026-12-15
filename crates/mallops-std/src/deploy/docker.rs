//! `std/deploy.docker`: `mallops serve` in a detached container (store mounted read-only).
//!
//! Ownership: every container carries the label `mallops.deploy=<blake3(state_dir)>`; a container
//! is only ever removed after `docker inspect` shows that label, so a foreign container that
//! happens to have our name is refused, never deleted.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context, DraftPayload,
    Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use serde_json::Value;

use super::{Common, Launcher, Record, health, http_get, read_record, state_file};

const LABEL: &str = "mallops.deploy";
const POLL: Duration = Duration::from_millis(300);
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
        Self {
            spec: BlockSpec::new("std/deploy.docker", "1.0.0", Stage::Deploy)
                .with_input(Port::new("package", ArtifactKind::Package))
                .with_output(Port::new("deployment", ArtifactKind::Blob).with_format("json")),
            launcher,
        }
    }
}

impl Block for DeployDocker {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        let c: Common =
            serde_json::from_value(config.clone()).map_err(|e| Error::Config(e.to_string()))?;
        c.check()?;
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
            let l = &self.launcher;
            if l.state_dir.as_os_str().is_empty() {
                return Err(Error::Runtime(
                    "std/deploy.docker needs a pipeline file to locate its state".into(),
                ));
            }
            if let Some(name) = &cfg.auth_token_secret {
                ctx.secret(name)?;
            }
            let package = inputs.get("package")?.id().to_string();
            let record = deploy(l, &cfg, &package, ctx).await?;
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
    image: &'a str,
    container: &'a str,
    label: &'a str,
    package: &'a str,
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
    let host = if c.host.contains(':') && !c.host.starts_with('[') {
        format!("[{}]", c.host)
    } else {
        c.host.clone()
    };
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
    if let Some(n) = &c.auth_token_secret {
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
            s.package,
            "--host",
            "0.0.0.0",
            "--port",
            &INNER_PORT.to_string(),
        ]
        .map(String::from),
    );
    if c.trust_unsafe_flavors {
        a.push("--trust-unsafe-flavors".into());
    }
    if let Some(n) = &c.auth_token_secret {
        a.extend(["--auth-token-secret".into(), n.clone()]);
    }
    Ok(a)
}

/// Runs `docker args…`: `(success, stdout, stderr)`.
async fn docker(args: &[String]) -> Result<(bool, String, String), Error> {
    let out = tokio::process::Command::new("docker")
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .map_err(|e| Error::Runtime(format!("cannot run `docker`: {e}")))?;
    Ok((
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).trim().to_owned(),
        String::from_utf8_lossy(&out.stderr).trim().to_owned(),
    ))
}

fn strs(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

/// Ownership label and running state of `container`; `None` if it does not exist.
async fn inspect(container: &str) -> Result<Option<(String, bool)>, Error> {
    let fmt = format!("{{{{index .Config.Labels \"{LABEL}\"}}}} {{{{.State.Running}}}}");
    let (ok, out, err) = docker(&strs(&["inspect", "--format", &fmt, container])).await?;
    if !ok {
        return if err.contains("No such") {
            Ok(None)
        } else {
            Err(Error::Runtime(format!("docker inspect {container}: {err}")))
        };
    }
    let (label, running) = out.rsplit_once(' ').unwrap_or((&out, ""));
    Ok(Some((label.to_owned(), running == "true")))
}

/// `docker rm -f` of `container` if it is ours; absent is fine, foreign is refused.
async fn remove_owned(container: &str, label: &str) -> Result<bool, Error> {
    match inspect(container).await? {
        None => Ok(false),
        Some((l, _)) if l == label => {
            let (ok, _, err) = docker(&strs(&["rm", "-f", container])).await?;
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

async fn deploy(l: &Launcher, cfg: &Common, package: &str, ctx: &Context) -> Result<Record, Error> {
    let image = cfg.image.as_deref().unwrap_or_default();
    let label = owner_label(&l.state_dir);
    let container = container_name(&cfg.name, &label);
    let probe = cfg.probe_addr();
    let endpoint = cfg.endpoint();
    let store_dir = l
        .store_dir
        .as_deref()
        .ok_or_else(|| Error::Config("std/deploy.docker needs `store: { kind: local }`".into()))?;

    if let Some(old) = read_record(&l.state_dir, &cfg.name)? {
        let running = matches!(inspect(&container).await?, Some((l, true)) if l == label);
        let same = old.target == "docker"
            && old.package == package
            && old.endpoint == endpoint
            && old.image.as_deref() == Some(image)
            && running
            && health(&probe)
                .await
                .is_some_and(|h| h["package"] == package);
        if same {
            return Ok(old);
        }
        stop(&old, &l.state_dir).await?;
    }
    // A leftover of a failed earlier start (no record) is cleaned, a foreign one refused.
    remove_owned(&container, &label).await?;

    std::fs::create_dir_all(&l.state_dir)
        .map_err(|e| Error::Runtime(format!("{}: {e}", l.state_dir.display())))?;
    let pipeline = state_file(&l.state_dir, &cfg.name, "pipeline.yaml");
    std::fs::write(&pipeline, PIPELINE)
        .map_err(|e| Error::Runtime(format!("{}: {e}", pipeline.display())))?;
    let bin: Option<PathBuf> = cfg
        .mallops_bin
        .as_deref()
        .map(std::path::absolute)
        .transpose()
        .map_err(|e| Error::Config(format!("`mallops_bin`: {e}")))?;
    let args = run_args(&RunSpec {
        cfg,
        image,
        container: &container,
        label: &label,
        package,
        store_dir,
        pipeline: &pipeline,
        mallops_bin: bin.as_deref(),
    })?;
    let (ok, _, err) = docker(&args).await?;
    if !ok {
        // `docker run` may have created the container before failing (e.g. port in use).
        let _ = remove_owned(&container, &label).await;
        return Err(Error::Runtime(format!("docker run: {err}")));
    }

    let deadline = Instant::now() + Duration::from_secs(cfg.ready_timeout_secs);
    let outcome = loop {
        if ctx.cancel().is_cancelled() {
            break Err(Error::Cancelled);
        }
        if !matches!(inspect(&container).await?, Some((_, true))) {
            break Err(Error::Runtime("container exited".into()));
        }
        if let Ok((200, body)) = http_get(&probe, "/ready").await
            && serde_json::from_str::<Value>(&body).is_ok_and(|v| v["package"] == package)
        {
            break Ok(());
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
        let logs = docker(&strs(&["logs", "--tail", "20", &container])).await;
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
        target: "docker".into(),
        name: cfg.name.clone(),
        package: package.into(),
        endpoint,
        pid: None,
        container: Some(container.clone()),
        image: Some(image.into()),
    };
    let rec_path = state_file(&l.state_dir, &cfg.name, "json");
    let bytes = serde_json::to_vec_pretty(&record)
        .map_err(|e| Error::Runtime(format!("deployment record: {e}")))?;
    if let Err(e) = std::fs::write(&rec_path, bytes) {
        let _ = remove_owned(&container, &label).await;
        return Err(Error::Runtime(format!("{}: {e}", rec_path.display())));
    }
    Ok(record)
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
    use super::*;

    fn cfg() -> Common {
        serde_json::from_value(serde_json::json!({
            "name": "api", "host": "0.0.0.0", "port": 9000, "image": "img:1",
            "auth_token_secret": "TOK", "trust_unsafe_flavors": true
        }))
        .unwrap()
    }

    #[test]
    fn label_name_and_argv() {
        let label = owner_label(Path::new("/a/.mallops-deploy"));
        assert_eq!(label.len(), 64);
        assert_ne!(label, owner_label(Path::new("/b/.mallops-deploy")));
        let container = container_name("api", &label);
        assert_eq!(container, format!("mallops-api-{}", &label[..8]));

        let c = cfg();
        let spec = |bin| RunSpec {
            cfg: &c,
            image: "img:1",
            container: &container,
            label: &label,
            package: "PKG",
            store_dir: Path::new("/s"),
            pipeline: Path::new("/p.yaml"),
            mallops_bin: bin,
        };
        let a = run_args(&spec(Some(Path::new("/bin/mallops")))).unwrap();
        let joined = a.join(" ");
        assert!(joined.starts_with(&format!(
            "run -d --name {container} --label mallops.deploy={label} -p 0.0.0.0:9000:8080 "
        )));
        assert!(joined.contains("--mount type=bind,src=/s,dst=/store,readonly"));
        assert!(joined.contains("dst=/usr/local/bin/mallops,readonly"));
        // The secret travels by name only, never by value.
        assert!(joined.contains("-e MALLOPS_SECRET_TOK img:1 mallops -f /deploy/mallops.yaml serve PKG --host 0.0.0.0 --port 8080 --trust-unsafe-flavors --auth-token-secret TOK"));
        assert!(
            !run_args(&spec(None))
                .unwrap()
                .join(" ")
                .contains("/usr/local/bin")
        );

        let bad = RunSpec {
            store_dir: Path::new("/a,b"),
            ..spec(None)
        };
        assert!(run_args(&bad).is_err());
    }
}
