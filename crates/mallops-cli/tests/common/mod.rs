//! Shared test utilities for CLI integration tests.

use std::fs;
use std::io::{BufRead as _, BufReader};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

pub const BIN: &str = env!("CARGO_BIN_EXE_mallops");

/// Tempdir wrapper that makes read-only store trees writable before cleanup.
pub struct WorkDir(tempfile::TempDir);

impl WorkDir {
    pub fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }

    pub fn write(&self, rel: &str, content: &str) -> PathBuf {
        let p = self.path().join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&p, content).unwrap();
        p
    }
}

impl Drop for WorkDir {
    fn drop(&mut self) {
        make_tree_writable(self.path());
    }
}

#[cfg(unix)]
pub fn make_tree_writable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;

    let mut stack = vec![path.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(meta) = fs::symlink_metadata(&cur) else {
            continue;
        };
        let ft = meta.file_type();
        if ft.is_dir() {
            let _ = fs::set_permissions(&cur, fs::Permissions::from_mode(0o755));
            if let Ok(entries) = fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    stack.push(entry.path());
                }
            }
        } else if ft.is_file() {
            let _ = fs::set_permissions(&cur, fs::Permissions::from_mode(0o644));
        }
    }
}

#[cfg(not(unix))]
pub fn make_tree_writable(path: &Path) {
    let mut stack = vec![path.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(meta) = fs::symlink_metadata(&cur) else {
            continue;
        };
        if meta.is_file() {
            let mut perms = meta.permissions();
            perms.set_readonly(false);
            let _ = fs::set_permissions(&cur, perms);
        } else if meta.is_dir() {
            if let Ok(entries) = fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    stack.push(entry.path());
                }
            }
        }
    }
}

pub fn run_cli(cwd: &Path, args: &[&str]) -> Output {
    Command::new(BIN)
        .current_dir(cwd)
        .args(args)
        .output()
        .expect("failed to execute mallops binary")
}

pub fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

pub fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// Runs the CLI in `wd`, asserting exit code 0, and returns stdout.
#[allow(dead_code)] // used by gc.rs and models.rs
pub fn ok(wd: &WorkDir, args: &[&str]) -> String {
    let out = run_cli(wd.path(), args);
    assert!(out.status.success(), "{args:?}: {}", stderr(&out));
    stdout(&out)
}

#[allow(dead_code)] // used by ingest.rs
pub fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).expect("json file must exist")).unwrap()
}

/// Kills and reaps the child on drop, so a failing assert never leaks a server.
#[allow(dead_code)] // used by api.rs, serve.rs and churn_smartcore_e2e.rs
pub struct Kill(pub Child);

impl Deref for Kill {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl DerefMut for Kill {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A running `mallops api`; its stdout is read up to the `listening on` line.
#[allow(dead_code)] // used by api.rs and api_runs.rs
pub struct Api {
    pub child: Kill,
    pub out: BufReader<ChildStdout>,
    pub addr: String,
}

/// Starts `mallops api --port 0 <args>` in `wd` and reads its `listening on http://<addr>` line.
#[allow(dead_code)] // used by api.rs and api_runs.rs
pub fn spawn_api(wd: &WorkDir, args: &[&str], env: &[(&str, &str)]) -> Api {
    let mut child = Kill(
        Command::new(BIN)
            .current_dir(wd.path())
            .args(["api", "--port", "0"])
            .args(args)
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    out.read_line(&mut line).unwrap();
    let addr = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("stdout: {line:?}"))
        .to_owned();
    Api { child, out, addr }
}

/// Starts `mallops serve --port 0 <args>` in `cwd` and returns the child with the served package id and
/// `host:port`, read from its `serving <id> on http://<addr>` line.
#[cfg(unix)]
#[allow(dead_code)] // used by serve.rs
pub fn spawn_serve(cwd: &Path, args: &[&str]) -> (Kill, String, String) {
    let mut child = Kill(
        Command::new(BIN)
            .current_dir(cwd)
            .args(["serve", "--port", "0"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let (id, addr) = line
        .trim()
        .strip_prefix("serving ")
        .and_then(|r| r.split_once(" on http://"))
        .unwrap_or_else(|| panic!("stdout: {line:?}"));
    let (id, addr) = (id.to_owned(), addr.to_owned());
    (child, id, addr)
}

/// Sends a raw HTTP request to `addr` and returns the whole response.
#[cfg(unix)]
#[allow(dead_code)] // used by serve.rs
pub fn http(addr: &str, req: &str) -> String {
    use std::io::{Read as _, Write as _};

    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(req.as_bytes()).unwrap();
    let mut res = String::new();
    s.read_to_string(&mut res).unwrap();
    res
}

/// Synthetic binary-classification CSV whose `x1` column is offset by `shift`.
#[allow(dead_code)] // used by gc.rs, models.rs and deploy*.rs
pub fn csv_shift(shift: f64) -> String {
    let mut s = String::from("x1,x2,y\n");
    for i in 0..40 {
        let y = i % 2;
        s += &format!(
            "{},{},{y}\n",
            f64::from(y) * 2.0 + f64::from(i) / 40.0 + shift,
            f64::from(i % 7) / 7.0
        );
    }
    s
}

/// Training data of the deploy tests; `extra` adds a row (another package).
#[allow(dead_code)] // used by deploy*.rs
pub fn csv(extra: bool) -> String {
    let mut s = csv_shift(0.0);
    if extra {
        s += "0.5,0.5,1\n";
    }
    s
}

/// Polls `cond` every 50 ms until it holds or `limit` elapses.
#[allow(dead_code)] // used by ctrl_c.rs and deploy.rs
pub fn wait_until(limit: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    cond()
}

/// Returns whether process `pid` exists (`kill -0`).
#[cfg(unix)]
#[allow(dead_code)] // used by api.rs, ctrl_c.rs, deploy.rs and serve.rs
pub fn alive(pid: impl std::fmt::Display) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap()
        .success()
}

/// A TCP port nobody listens on (right now).
#[allow(dead_code)] // used by deploy*.rs
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Pipeline up to `std/package` plus the `deploy` block `deploy_with` (its `use:` and `with:`).
#[allow(dead_code)] // used by deploy*.rs
pub fn deploy_pipeline(deploy_with: &str) -> String {
    format!(
        r#"version: 1
name: deploy-e2e
blocks:
  raw: {{ use: std/ingest.csv, with: {{ path: d.csv }} }}
  features:
    use: std/preprocess.tabular
    in: {{ data: raw.dataset }}
    with: {{ target: y, steps: [ {{ split: {{ test: 0.25, seed: 1 }} }} ] }}
  model:
    use: std/train.smartcore
    in: {{ train: features.train }}
    with: {{ algorithm: logistic_regression, target: y }}
  package:
    use: std/package
    in: {{ model: model.model, preprocess: features.transform }}
  deploy:
    in: {{ package: package.package }}
    {deploy_with}
"#
    )
}

/// `sh` script of a `std/external` step that emits a hand-made `mallops-graph` package.
#[cfg(unix)]
#[allow(dead_code)] // used by deploy.rs and serve.rs
pub const GRAPH_PACKAGE: &str = r#"mkdir p && echo "{\"schema_version\":2,\"flavor\":\"mallops-graph\"}" > p/package.json && echo "{\"protocol_version\":1,\"status\":\"produced\",\"outputs\":{\"package\":{\"path\":\"p\",\"kind\":\"package\",\"format\":\"dir\",\"flavor\":\"mallops-graph\"}}}" > outputs.json"#;

/// The record of deployment `t` in `wd`.
#[allow(dead_code)] // used by deploy*.rs
pub fn deploy_record(wd: &WorkDir) -> Value {
    let b = std::fs::read(wd.path().join(".mallops-deploy/t.json")).unwrap();
    serde_json::from_slice(&b).unwrap()
}

#[cfg(unix)]
#[allow(dead_code)] // used by deploy*.rs
pub const SERVE_TOKEN: &str = "serve-t0ken-do-not-print";
#[cfg(unix)]
#[allow(dead_code)] // used by deploy*.rs
pub const API_TOKEN: &str = "api-t0ken";

#[cfg(unix)]
#[allow(dead_code)] // used by deploy*.rs
/// `(status, body)` of an authenticated `GET` on the control API.
pub fn api_get(api: &Api, path: &str) -> (u16, String) {
    let res = http(
        &api.addr,
        &format!(
            "GET {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {API_TOKEN}\r\n\
             Connection: close\r\n\r\n",
            api.addr
        ),
    );
    let (head, body) = res.split_once("\r\n\r\n").unwrap();
    assert!(
        !res.contains(SERVE_TOKEN),
        "token in the response of {path}"
    );
    (
        head.split(' ').nth(1).unwrap().parse().unwrap(),
        body.to_owned(),
    )
}

#[cfg(unix)]
#[allow(dead_code)] // used by deploy*.rs
/// The API with the server token secret set to `serve_token`, or not set at all.
pub fn control_api(wd: &WorkDir, serve_token: Option<&str>) -> Api {
    let mut env = vec![("MALLOPS_SECRET_API_TOKEN", API_TOKEN)];
    if let Some(t) = serve_token {
        env.push(("MALLOPS_SECRET_SERVE_TOKEN", t));
    }
    spawn_api(wd, &["--token-secret", "API_TOKEN"], &env)
}

#[cfg(unix)]
#[allow(dead_code)] // used by deploy*.rs
/// Kills the API and checks that it never printed the server token.
pub fn finish(mut api: Api) {
    use std::io::Read as _;

    let _ = api.child.kill();
    let mut text = String::new();
    api.out.read_to_string(&mut text).unwrap();
    let mut err = api.child.stderr.take().unwrap();
    err.read_to_string(&mut text).unwrap();
    assert!(!text.contains(SERVE_TOKEN), "token in the API output");
}

#[cfg(unix)]
#[allow(dead_code)] // used by deploy*.rs
pub fn assert_error(api: &Api, name: &str, status: u16, code: &str) {
    let (st, body) = api_get(api, &format!("/v1/deployments/{name}/metrics"));
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (st, v["error"]["code"].as_str()),
        (status, Some(code)),
        "{name}: {body}"
    );
}
