//! `mallops api` skeleton (issue #195): token, `Host` check, CORS, body limit, shutdown.
#![cfg(unix)]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::io::{BufRead as _, BufReader, Read as _};
use std::process::{Child, ChildStdout, Command, Stdio};

use common::{BIN, WorkDir, http, run_cli, stderr};

struct Api {
    child: Child,
    out: BufReader<ChildStdout>,
    addr: String,
}

/// Starts `mallops api --port 0 <args>` and reads its `listening on http://<addr>` line.
fn spawn(wd: &WorkDir, args: &[&str], env: &[(&str, &str)]) -> Api {
    let mut child = Command::new(BIN)
        .current_dir(wd.path())
        .args(["api", "--port", "0"])
        .args(args)
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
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

impl Api {
    /// Raw response of `method path` with `Host: <addr>` and the extra `headers` lines.
    fn req(&self, method: &str, path: &str, headers: &str) -> String {
        let host = if headers.contains("Host:") {
            String::new()
        } else {
            format!("Host: {}\r\n", self.addr)
        };
        let req = format!("{method} {path} HTTP/1.1\r\n{host}{headers}Connection: close\r\n\r\n");
        http(&self.addr, &req)
    }

    /// SIGTERM, then the exit success and the rest of stdout and stderr.
    fn stop(mut self) -> (bool, String, String) {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        let status = self.child.wait().unwrap();
        let (mut out, mut err) = (String::new(), String::new());
        self.out.read_to_string(&mut out).unwrap();
        let mut e = self.child.stderr.take().unwrap();
        e.read_to_string(&mut err).unwrap();
        (status.success(), out, err)
    }
}

fn status(res: &str) -> &str {
    res.split(' ').nth(1).unwrap()
}

fn error_code(res: &str) -> String {
    let body = res.split_once("\r\n\r\n").unwrap().1;
    let v: serde_json::Value = serde_json::from_str(body).unwrap_or_else(|_| panic!("{res}"));
    v["error"]["code"].as_str().unwrap().to_owned()
}

#[test]
fn guards_every_request_and_prints_the_token_once() {
    let wd = WorkDir::new();
    let mut api = spawn(&wd, &["-v", "--cors-origin", "http://ui.test"], &[]);
    let mut line = String::new();
    api.out.read_line(&mut line).unwrap();
    let token = line
        .trim()
        .strip_prefix("token: ")
        .unwrap_or_else(|| panic!("stdout: {line:?}"))
        .to_owned();
    assert_eq!(token.len(), 32, "{token}");
    let auth = format!("Authorization: Bearer {token}\r\n");

    // Token: missing, wrong, then right (scheme case-insensitive).
    let res = api.req("GET", "/v1/health", "");
    assert_eq!(status(&res), "401", "{res}");
    assert_eq!(error_code(&res), "unauthorized");
    assert!(
        res.to_ascii_lowercase()
            .contains("www-authenticate: bearer"),
        "{res}"
    );
    let res = api.req("GET", "/v1/health", "Authorization: Bearer nope\r\n");
    assert_eq!(status(&res), "401", "{res}");
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Authorization: bearer {token}\r\n"),
    );
    assert_eq!(status(&res), "200", "{res}");
    let body: serde_json::Value =
        serde_json::from_str(res.split_once("\r\n\r\n").unwrap().1).unwrap();
    let version = env!("CARGO_PKG_VERSION");
    assert_eq!(
        body,
        serde_json::json!({ "status": "ok", "version": version })
    );

    // Host: foreign rejected even with the token; localhost and [::1] with any port accepted.
    let res = api.req("GET", "/v1/health", &format!("Host: evil.test\r\n{auth}"));
    assert_eq!(status(&res), "400", "{res}");
    assert_eq!(error_code(&res), "host_not_allowed");
    for host in ["localhost:1234", "[::1]", "LOCALHOST"] {
        let res = api.req("GET", "/v1/health", &format!("Host: {host}\r\n{auth}"));
        assert_eq!(status(&res), "200", "{host}: {res}");
    }

    // CORS: only the allowed origin gets headers; its preflight needs no token.
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Origin: http://ui.test\r\n{auth}"),
    );
    let lower = res.to_ascii_lowercase();
    assert!(
        lower.contains("access-control-allow-origin: http://ui.test\r\n"),
        "{res}"
    );
    assert!(lower.contains("vary: origin\r\n"), "{res}");
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Origin: http://evil.test\r\n{auth}"),
    );
    assert_eq!(status(&res), "200", "{res}");
    assert!(
        !res.to_ascii_lowercase().contains("access-control-"),
        "{res}"
    );
    let preflight = "Access-Control-Request-Method: POST\r\n";
    let res = api.req(
        "OPTIONS",
        "/v1/health",
        &format!("Origin: http://ui.test\r\n{preflight}"),
    );
    assert_eq!(status(&res), "204", "{res}");
    let lower = res.to_ascii_lowercase();
    assert!(
        lower.contains("access-control-allow-origin: http://ui.test\r\n"),
        "{res}"
    );
    assert!(
        lower.contains("access-control-allow-methods: get, post, put\r\n"),
        "{res}"
    );
    assert!(
        lower.contains("access-control-allow-headers: authorization, content-type, if-match\r\n"),
        "{res}"
    );
    let res = api.req(
        "OPTIONS",
        "/v1/health",
        &format!("Origin: http://evil.test\r\n{preflight}"),
    );
    assert_eq!(status(&res), "401", "{res}");
    assert!(
        !res.to_ascii_lowercase().contains("access-control-"),
        "{res}"
    );

    // Body limit, also on a route that never reads the body; unknown path.
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Content-Length: 1048577\r\n{auth}"),
    );
    assert_eq!(status(&res), "413", "{res}");
    assert_eq!(error_code(&res), "payload_too_large");
    let res = api.req("GET", "/v1/nope", &auth);
    assert_eq!(status(&res), "404", "{res}");
    assert_eq!(error_code(&res), "not_found");

    let (ok, out, err) = api.stop();
    assert!(ok, "exit after SIGTERM: {err}");
    assert!(!out.contains(&token), "token printed again: {out}");
    assert!(!err.contains(&token), "token logged: {err}");
}

#[test]
fn token_from_secret_is_never_printed() {
    let wd = WorkDir::new();
    let env = [("MALLOPS_SECRET_API_TOKEN", "s3cr3t-value")];
    let api = spawn(&wd, &["-v", "--token-secret", "API_TOKEN"], &env);
    let res = api.req(
        "GET",
        "/v1/health",
        "Authorization: Bearer s3cr3t-value\r\n",
    );
    assert_eq!(status(&res), "200", "{res}");
    let res = api.req("GET", "/v1/health", "Authorization: Bearer wrong\r\n");
    assert_eq!(status(&res), "401", "{res}");
    let (ok, out, err) = api.stop();
    assert!(ok, "{err}");
    assert!(!out.contains("s3cr3t") && !out.contains("token"), "{out}");
    assert!(!err.contains("s3cr3t"), "{err}");
}

#[test]
fn rejects_wildcard_origin_and_missing_secret() {
    let wd = WorkDir::new();
    let out = run_cli(wd.path(), &["api", "--port", "0", "--cors-origin", "*"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("--cors-origin `*` is not allowed"),
        "{}",
        stderr(&out)
    );
    let out = run_cli(
        wd.path(),
        &["api", "--port", "0", "--token-secret", "NOPE_195"],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("MALLOPS_SECRET_NOPE_195"),
        "{}",
        stderr(&out)
    );
}
