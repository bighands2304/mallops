//! `std/deploy.local` / `std/deploy.docker`: start `mallops serve` on a package as a detached
//! process or a Docker container (issue #117).
//!
//! The block is a DAG node with input `package` and output `deployment` (a JSON blob), never
//! cached. It waits only until the server is ready (bounded), not for its whole life: that would
//! block the run (ADR-0007 D5). State lives per machine in `<state_dir>/<name>.json` (the record,
//! also the output payload) and `<name>.log` (appended, never rotated), outside the artifact
//! store. Because it needs the `mallops` binary, blocks are registered with
//! [`register_deploy`], not by `register_std`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use mallops_core::{BlockRegistry, Error};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

#[cfg(feature = "deploy-docker")]
mod docker;
#[cfg(feature = "deploy-local")]
mod local;

/// How a deploy block starts the server; supplied by the host (the CLI), plain data.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Launcher {
    /// Executable that understands `serve <package> --host H --port P …` (the `mallops` binary).
    pub program: PathBuf,
    /// Arguments placed before `serve` (e.g. `-f <abs pipeline>`).
    pub args: Vec<String>,
    /// Directory of the per-machine state (`<name>.json`, `<name>.log`), absolute. Empty = the
    /// host has no pipeline: deploy blocks fail when run.
    pub state_dir: PathBuf,
    /// Absolute directory of the local artifact store (`None` for other store kinds).
    pub store_dir: Option<PathBuf>,
}

impl Launcher {
    /// Creates a launcher.
    #[must_use]
    pub fn new(
        program: PathBuf,
        args: Vec<String>,
        state_dir: PathBuf,
        store_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            program,
            args,
            state_dir,
            store_dir,
        }
    }
}

/// Registers the feature-enabled deploy blocks (`std/deploy.local`, `std/deploy.docker`).
///
/// # Errors
///
/// [`Error::Validation`] if a deploy block id is already registered.
#[allow(unused_variables)]
pub fn register_deploy(registry: &mut BlockRegistry, launcher: Launcher) -> Result<(), Error> {
    #[cfg(feature = "deploy-local")]
    registry.register(Arc::new(local::DeployLocal::new(launcher.clone())))?;
    #[cfg(feature = "deploy-docker")]
    registry.register(Arc::new(docker::DeployDocker::new(launcher)))?;
    Ok(())
}

/// What a deploy leaves behind: the payload of the `deployment` artifact and the state file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub(crate) target: String,
    pub(crate) name: String,
    pub(crate) package: String,
    pub(crate) endpoint: String,
    /// Process id of the server (`local`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pid: Option<u32>,
    /// Container name (`docker`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) container: Option<String>,
    /// Image (`docker`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) image: Option<String>,
}

/// Common `with:` of the deploy blocks.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Common {
    pub(crate) name: String,
    #[serde(default = "default_host")]
    pub(crate) host: String,
    #[serde(default = "default_port")]
    pub(crate) port: u16,
    #[serde(default)]
    pub(crate) trust_unsafe_flavors: bool,
    pub(crate) auth_token_secret: Option<String>,
    #[serde(default = "default_ready_timeout")]
    pub(crate) ready_timeout_secs: u64,
    /// `docker` only: image with `mallops` in `PATH` (unless `mallops_bin`).
    pub(crate) image: Option<String>,
    /// `docker` only: host path of a `mallops` binary mounted read-only into the container.
    pub(crate) mallops_bin: Option<String>,
}

fn default_host() -> String {
    "127.0.0.1".into()
}
fn default_port() -> u16 {
    8080
}
fn default_ready_timeout() -> u64 {
    60
}

impl Common {
    pub(crate) fn check(&self) -> Result<(), Error> {
        let ok_name = !self.name.is_empty()
            && self.name.len() <= 63
            && self
                .name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
        if !ok_name {
            return Err(Error::Config(
                "`name` must be 1-63 characters of [a-z0-9_-]".into(),
            ));
        }
        if self.port == 0 {
            return Err(Error::Config("`port` must not be 0".into()));
        }
        if self.host.is_empty() {
            return Err(Error::Config("`host` must not be empty".into()));
        }
        if self.auth_token_secret.as_deref() == Some("") {
            return Err(Error::Config(
                "`auth_token_secret` must not be empty".into(),
            ));
        }
        Ok(())
    }

    /// `host:port` the server answers on; a wildcard bind is probed on loopback.
    pub(crate) fn probe_addr(&self) -> String {
        probe_addr(&self.host, self.port)
    }

    pub(crate) fn endpoint(&self) -> String {
        format!("http://{}:{}", self.host, self.port)
    }
}

fn probe_addr(host: &str, port: u16) -> String {
    let host = if matches!(host, "0.0.0.0" | "::" | "[::]") {
        "127.0.0.1"
    } else {
        host
    };
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// `<state_dir>/<name>.<ext>`.
pub(crate) fn state_file(state_dir: &Path, name: &str, ext: &str) -> PathBuf {
    state_dir.join(format!("{name}.{ext}"))
}

pub(crate) fn read_record(state_dir: &Path, name: &str) -> Result<Option<Record>, Error> {
    let path = state_file(state_dir, name, "json");
    match std::fs::read(&path) {
        Ok(b) => serde_json::from_slice(&b)
            .map(Some)
            .map_err(|e| Error::Runtime(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::Runtime(format!("{}: {e}", path.display()))),
    }
}

/// Minimal `GET` (HTTP/1.0, so no chunking): status and body, 2 s overall timeout.
pub(crate) async fn http_get(addr: &str, path: &str) -> Result<(u16, String), Error> {
    let fail = |e: &dyn std::fmt::Display| Error::Runtime(format!("GET {addr}{path}: {e}"));
    let work = async {
        let mut s = tokio::net::TcpStream::connect(addr).await?;
        s.write_all(format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n").as_bytes())
            .await?;
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await?;
        Ok::<_, std::io::Error>(raw)
    };
    let raw = tokio::time::timeout(Duration::from_secs(2), work)
        .await
        .map_err(|_| fail(&"timed out"))?
        .map_err(|e| fail(&e))?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| fail(&"malformed response"))?;
    Ok((status, body.to_owned()))
}

/// `GET /health` as JSON; `None` when nothing answers.
pub(crate) async fn health(addr: &str) -> Option<serde_json::Value> {
    let (200, body) = http_get(addr, "/health").await.ok()? else {
        return None;
    };
    serde_json::from_str(&body).ok()
}

/// Stops deployment `name` recorded in `state_dir` and removes its record.
///
/// Local: SIGTERM to the server's process group only if `/health` shows the recorded pid still
/// serving that package (a recycled pid is never signalled), SIGKILL after 10 s. A server that
/// no longer answers is gone: only the record is removed. Docker: `docker rm -f` of the
/// container, only if it carries this state directory's ownership label.
///
/// # Errors
///
/// [`Error::Config`] if there is no such deployment, [`Error::Runtime`] on I/O failure or when
/// the process cannot be stopped.
pub async fn stop(state_dir: &Path, name: &str) -> Result<String, Error> {
    let record = read_record(state_dir, name)?
        .ok_or_else(|| Error::Config(format!("no deployment named `{name}`")))?;
    let note = match record.target.as_str() {
        #[cfg(feature = "deploy-local")]
        "local" => local::stop(&record).await?,
        #[cfg(feature = "deploy-docker")]
        "docker" => docker::stop(&record, state_dir).await?,
        other => {
            return Err(Error::Runtime(format!(
                "deployment `{name}` has target `{other}`, not supported by this build"
            )));
        }
    };
    let _ = std::fs::remove_file(state_file(state_dir, name, "json"));
    Ok(note)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn common(name: &str, port: u16) -> Common {
        Common {
            name: name.into(),
            host: default_host(),
            port,
            trust_unsafe_flavors: false,
            auth_token_secret: None,
            ready_timeout_secs: 1,
            image: None,
            mallops_bin: None,
        }
    }

    #[test]
    fn name_and_port_are_checked() {
        assert!(common("ok-name_1", 80).check().is_ok());
        for bad in ["", "Up", "a b", "a/b", &"x".repeat(64)] {
            assert!(common(bad, 80).check().is_err(), "{bad}");
        }
        assert!(common("a", 0).check().is_err());
    }

    #[test]
    fn wildcard_hosts_probe_loopback() {
        assert_eq!(probe_addr("0.0.0.0", 1), "127.0.0.1:1");
        assert_eq!(probe_addr("::1", 1), "[::1]:1");
        assert_eq!(probe_addr("example", 1), "example:1");
    }

    #[tokio::test]
    async fn get_parses_status_and_body_and_missing_record_errors() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            s.write_all(b"HTTP/1.0 200 OK\r\ncontent-length: 11\r\n\r\n{\"pid\":123}")
                .await
                .unwrap();
        });
        assert_eq!(health(&addr).await.unwrap()["pid"], 123);

        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            stop(dir.path(), "nope").await,
            Err(Error::Config(m)) if m.contains("no deployment")
        ));
    }
}
