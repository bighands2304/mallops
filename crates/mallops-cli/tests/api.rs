//! `mallops api` skeleton (issue #195): token, `Host` check, CORS, body limit, shutdown.
#![cfg(unix)]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::io::{BufRead as _, Read as _};
use std::process::Command;

use common::{Api, BIN, WorkDir, http, run_cli, spawn_api, stderr, stdout};
use insta::assert_snapshot;
use serde_json::Value;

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

/// Dropping an `Api` without `stop()` (a panicking test) must not leak the server.
#[test]
fn drop_kills_the_server() {
    let wd = WorkDir::new();
    let api = spawn_api(&wd, &[], &[]);
    let pid = api.child.id();
    assert!(common::alive(pid));
    drop(api);
    assert!(!common::alive(pid));
}

fn status(res: &str) -> &str {
    res.split(' ').nth(1).unwrap()
}

/// Whether the response, lowercased, contains `s`.
fn has(res: &str, s: &str) -> bool {
    res.to_ascii_lowercase().contains(s)
}

fn error_code(res: &str) -> String {
    let body = res.split_once("\r\n\r\n").unwrap().1;
    let v: serde_json::Value = serde_json::from_str(body).unwrap_or_else(|_| panic!("{res}"));
    v["error"]["code"].as_str().unwrap().to_owned()
}

#[test]
fn guards_every_request_and_prints_the_token_once() {
    let wd = WorkDir::new();
    let mut api = spawn_api(&wd, &["-v", "--cors-origin", "http://ui.test"], &[]);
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
    assert!(has(&res, "www-authenticate: bearer"), "{res}");
    let res = api.req("GET", "/v1/health", "Authorization: Bearer nope\r\n");
    assert_eq!(status(&res), "401", "{res}");
    let res = api.req("GET", "/v1/health", &auth.replace("Bearer", "bearer"));
    assert_eq!(status(&res), "200", "{res}");
    let body: serde_json::Value =
        serde_json::from_str(res.split_once("\r\n\r\n").unwrap().1).unwrap();
    let version = env!("CARGO_PKG_VERSION");
    assert_eq!(
        body,
        serde_json::json!({ "status": "ok", "version": version })
    );

    // Host: foreign names and unspecified addresses rejected even with the token; loopback
    // in any form and localhost accepted.
    for host in ["evil.test", "0.0.0.0"] {
        let res = api.req("GET", "/v1/health", &format!("Host: {host}\r\n{auth}"));
        assert_eq!(status(&res), "400", "{host}: {res}");
        assert_eq!(error_code(&res), "host_not_allowed");
    }
    for host in [
        "localhost:1234",
        "LOCALHOST",
        "127.0.0.2",
        "[0:0:0:0:0:0:0:1]",
    ] {
        let res = api.req("GET", "/v1/health", &format!("Host: {host}\r\n{auth}"));
        assert_eq!(status(&res), "200", "{host}: {res}");
    }

    // CORS: only the allowed origin gets headers; its preflight needs no token.
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Origin: http://ui.test\r\n{auth}"),
    );
    assert!(
        has(&res, "access-control-allow-origin: http://ui.test\r\n"),
        "{res}"
    );
    assert!(has(&res, "vary: origin\r\n"), "{res}");
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Origin: http://evil.test\r\n{auth}"),
    );
    assert_eq!(status(&res), "200", "{res}");
    assert!(
        !has(&res, "access-control-") && has(&res, "vary: origin\r\n"),
        "{res}"
    );
    let preflight = "Access-Control-Request-Method: POST\r\n";
    let res = api.req(
        "OPTIONS",
        "/v1/health",
        &format!("Origin: http://ui.test\r\n{preflight}"),
    );
    assert_eq!(status(&res), "204", "{res}");
    assert!(
        has(&res, "access-control-allow-origin: http://ui.test\r\n"),
        "{res}"
    );
    assert!(
        has(
            &res,
            "access-control-allow-methods: get, post, put, delete\r\n"
        ),
        "{res}"
    );
    let headers =
        "access-control-allow-headers: authorization, content-type, if-match, if-none-match\r\n";
    assert!(has(&res, headers), "{res}");
    let res = api.req(
        "OPTIONS",
        "/v1/health",
        &format!("Origin: http://evil.test\r\n{preflight}"),
    );
    assert_eq!(status(&res), "401", "{res}");
    assert!(!has(&res, "access-control-"), "{res}");

    // Body limit, also on a route that never reads the body; unknown path; wrong method.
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
    let res = api.req(
        "POST",
        "/v1/health",
        &format!("Content-Length: 0\r\n{auth}"),
    );
    assert_eq!(status(&res), "405", "{res}");
    assert_eq!(error_code(&res), "method_not_allowed");

    let (ok, out, err) = api.stop();
    assert!(ok, "exit after SIGTERM: {err}");
    assert!(!out.contains(&token), "token printed again: {out}");
    assert!(!err.contains(&token), "token logged: {err}");
}

#[test]
fn token_from_secret_is_never_printed_and_cors_is_off_by_default() {
    let wd = WorkDir::new();
    let env = [("MALLOPS_SECRET_API_TOKEN", "s3cr3t-value")];
    let api = spawn_api(&wd, &["-v", "--token-secret", "API_TOKEN"], &env);
    let auth = "Authorization: Bearer s3cr3t-value\r\n";
    let res = api.req(
        "GET",
        "/v1/health",
        &format!("Origin: http://ui.test\r\n{auth}"),
    );
    assert_eq!(status(&res), "200", "{res}");
    assert!(
        !has(&res, "access-control-") && !has(&res, "vary:"),
        "{res}"
    );
    let (ok, out, err) = api.stop();
    assert!(ok, "{err}");
    assert!(!out.contains("s3cr3t") && !out.contains("token"), "{out}");
    assert!(!err.contains("s3cr3t"), "{err}");
}

#[test]
fn rejects_bad_origins_and_missing_or_blank_secret() {
    let wd = WorkDir::new();
    for origin in [
        "*",
        "http://*.test",
        "null",
        "http://ui.test/",
        "http://ui .test",
    ] {
        let out = run_cli(wd.path(), &["api", "--port", "0", "--cors-origin", origin]);
        assert_eq!(out.status.code(), Some(1), "{origin}");
        assert!(
            stderr(&out).contains("is not allowed"),
            "{origin}: {}",
            stderr(&out)
        );
    }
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
    let out = Command::new(BIN)
        .current_dir(wd.path())
        .args(["api", "--port", "0", "--token-secret", "BLANK_195"])
        .env("MALLOPS_SECRET_BLANK_195", "  ")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("token secret `BLANK_195` is empty"),
        "{}",
        stderr(&out)
    );
}

// ---- read endpoints (issue #196) ----

const TOKEN: &str = "tok-196";

const VALID: &str = "version: 1\nname: hello\nblocks:\n  hello:\n    use: core/noop\n  world:\n    use: core/noop\n    in:\n      in: hello.out\n";

const INVALID: &str = "version: 1\nname: broken\nblocks:\n  good:\n    use: core/noop\n  unknown_block:\n    use: std/missing\n  bad_input:\n    use: core/noop\n    in:\n      in: nonexistent.out\n";

/// `mallops api` on the `mallops.yaml` of `wd`, with the known bearer token.
fn spawn_read(wd: &WorkDir, env: &[(&str, &str)]) -> Api {
    let mut all = vec![("MALLOPS_SECRET_API_TOKEN", TOKEN)];
    all.extend_from_slice(env);
    spawn_api(wd, &["--token-secret", "API_TOKEN"], &all)
}

impl Api {
    /// `(status, body)` of an authenticated request with `body`.
    fn call(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        self.call_bytes(method, path, body.as_bytes())
    }

    fn call_bytes(&self, method: &str, path: &str, body: &[u8]) -> (u16, String) {
        self.call_with(method, path, "", body)
    }

    /// Like `call_bytes`, with extra header lines (each ending in `\r\n`).
    fn call_with(&self, method: &str, path: &str, headers: &str, body: &[u8]) -> (u16, String) {
        use std::io::Write as _;

        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\n{headers}\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            self.addr,
            body.len()
        )
        .into_bytes();
        req.extend_from_slice(body);
        let mut s = std::net::TcpStream::connect(&self.addr).unwrap();
        s.write_all(&req).unwrap();
        // A write that waits for something fails instead of hanging the test.
        s.set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        let mut res = Vec::new();
        s.read_to_end(&mut res).unwrap();
        let res = String::from_utf8(res).unwrap();
        let (head, body) = res.split_once("\r\n\r\n").unwrap();
        (
            head.split(' ').nth(1).unwrap().parse().unwrap(),
            body.to_owned(),
        )
    }

    fn json(&self, method: &str, path: &str, body: &str) -> (u16, Value) {
        let (status, text) = self.call(method, path, body);
        let v = serde_json::from_str(&text).unwrap_or_else(|_| panic!("{status}: {text}"));
        (status, v)
    }
}

fn cli_json(wd: &WorkDir, args: &[&str]) -> Value {
    serde_json::from_str(&stdout(&run_cli(wd.path(), args))).unwrap()
}

fn pretty(v: &Value) -> String {
    serde_json::to_string_pretty(v).unwrap()
}

#[test]
fn read_endpoints_return_the_cli_json_for_a_valid_and_an_invalid_file() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_read(&wd, &[]);

    let (st, blocks) = api.json("GET", "/v1/blocks", "");
    assert_eq!(
        (st, &blocks),
        (200, &cli_json(&wd, &["blocks", "list", "--json"]))
    );
    let (st, schema) = api.json("GET", "/v1/schema", "");
    assert_eq!(st, 200);
    assert_eq!(schema["title"], "PipelineConfig");
    assert_snapshot!("api_schema", pretty(&schema));

    // Valid file.
    let (st, p) = api.json("GET", "/v1/pipeline", "");
    assert_eq!(st, 200);
    assert_eq!(p["source"], VALID);
    assert_eq!(p["valid"], true);
    assert_eq!(p["errors"], serde_json::json!([]));
    assert_eq!(p["graph"], cli_json(&wd, &["graph", "--format", "json"]));
    assert_snapshot!("api_pipeline", pretty(&p));
    let (st, v) = api.json("POST", "/v1/pipeline/validate", VALID);
    assert_eq!((st, &v), (200, &cli_json(&wd, &["validate", "--json"])));
    // Validating saves nothing: not even the posted pipeline.
    let other = VALID.replace("hello", "other");
    assert_eq!(api.call("POST", "/v1/pipeline/validate", &other).0, 200);
    assert_eq!(
        std::fs::read_to_string(wd.path().join("mallops.yaml")).unwrap(),
        VALID
    );
    assert!(!wd.path().join(".mallops").exists());
    // JSON is YAML: the same pipeline as a JSON document.
    let doc = r#"{"version":1,"name":"hello","blocks":{"a":{"use":"core/noop"}}}"#;
    let (st, v) = api.json("POST", "/v1/pipeline/validate", doc);
    assert_eq!((st, v["valid"].as_bool()), (200, Some(true)));

    // Invalid file: `/v1/pipeline` stays 200, validate is 422 with the CLI errors as details.
    wd.write("mallops.yaml", INVALID);
    let cli = cli_json(&wd, &["validate", "--json"]);
    assert_eq!(cli["valid"], false);
    let (st, p) = api.json("GET", "/v1/pipeline", "");
    assert_eq!(st, 200);
    assert_eq!(
        (p["valid"].as_bool(), &p["graph"]),
        (Some(false), &Value::Null)
    );
    assert_eq!(p["errors"], cli["errors"]);
    let (st, e) = api.json("POST", "/v1/pipeline/validate", INVALID);
    assert_eq!(st, 422);
    assert_eq!(e["error"]["code"], "pipeline_invalid");
    assert_eq!(e["error"]["details"], cli["errors"]);

    // A syntax error is a report error too, named after the file like the CLI does.
    let broken = "version: 1\nblocks: [";
    wd.write("mallops.yaml", broken);
    let cli = cli_json(&wd, &["validate", "--json"]);
    let (st, e) = api.json("POST", "/v1/pipeline/validate", broken);
    assert_eq!(st, 422);
    assert_eq!(e["error"]["details"], cli["errors"]);

    // A body that is not UTF-8 fails the parse like any broken YAML.
    let (st, text) = api.call_bytes(
        "POST",
        "/v1/pipeline/validate",
        b"version: 1\nname: \xff\xfe\n",
    );
    assert_eq!(st, 422, "{text}");
    let e: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(e["error"]["code"], "pipeline_invalid");
    assert_eq!(e["error"]["details"].as_array().unwrap().len(), 1);
    api.stop();
}

#[test]
fn unsupported_backends_are_report_errors_like_the_cli() {
    let wd = WorkDir::new();
    let api = spawn_read(&wd, &[]);
    for section in ["store: { kind: s3 }", "lineage: [{ sink: kafka }]"] {
        let yaml = format!("version: 1\nname: p\n{section}\nblocks:\n  a: {{ use: core/noop }}\n");
        wd.write("mallops.yaml", &yaml);
        let cli = cli_json(&wd, &["validate", "--json"]);
        assert_eq!(cli["valid"], false, "{section}");
        let (st, p) = api.json("GET", "/v1/pipeline", "");
        assert_eq!(
            (st, &p["errors"], &p["graph"]),
            (200, &cli["errors"], &Value::Null)
        );
        assert_eq!(p["valid"], false);
        let (st, e) = api.json("POST", "/v1/pipeline/validate", &yaml);
        assert_eq!(
            (st, &e["error"]["details"]),
            (422, &cli["errors"]),
            "{section}"
        );
    }
    api.stop();
}

#[test]
fn artifact_endpoint_returns_id_and_manifest_only() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_read(&wd, &[]);
    let zeros = "0".repeat(64);
    // No store yet: 404, and the request does not create it.
    let (st, e) = api.json("GET", &format!("/v1/artifacts/{zeros}"), "");
    assert_eq!(
        (st, e["error"]["code"].as_str()),
        (404, Some("artifact_not_found"))
    );
    assert!(!wd.path().join(".mallops").exists());

    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let latest = std::fs::read_to_string(wd.path().join(".mallops/meta/runs/latest.json")).unwrap();
    let latest: Value = serde_json::from_str(&latest).unwrap();
    let id = latest["outputs"]["world"]["out"].as_str().unwrap();

    let (st, a) = api.json("GET", &format!("/v1/artifacts/{id}"), "");
    assert_eq!(st, 200);
    assert_eq!(a["id"], id);
    assert_eq!(a["manifest"]["parents"].as_array().unwrap().len(), 1);
    assert_eq!(a.as_object().unwrap().len(), 2, "{a}");
    assert_snapshot!("api_artifact", pretty(&a));

    let (st, e) = api.json("GET", &format!("/v1/artifacts/{zeros}"), "");
    assert_eq!(
        (st, e["error"]["code"].as_str()),
        (404, Some("artifact_not_found"))
    );
    for bad in ["nope", "ABC", &id.to_uppercase(), &id[1..]] {
        let (st, e) = api.json("GET", &format!("/v1/artifacts/{bad}"), "");
        assert_eq!(
            (st, e["error"]["code"].as_str()),
            (400, Some("invalid_artifact_id")),
            "{bad}"
        );
    }

    // The pipeline file is gone: 404 pipeline_not_found on every endpoint that reads it.
    std::fs::remove_file(wd.path().join("mallops.yaml")).unwrap();
    for path in ["/v1/pipeline", &format!("/v1/artifacts/{id}")] {
        let (st, e) = api.json("GET", path, "");
        assert_eq!(
            (st, e["error"]["code"].as_str()),
            (404, Some("pipeline_not_found")),
            "{path}"
        );
    }
    // An unparsable one is 422 for the artifact lookup.
    wd.write("mallops.yaml", "version: 1\nblocks: [");
    let (st, e) = api.json("GET", &format!("/v1/artifacts/{id}"), "");
    assert_eq!(
        (st, e["error"]["code"].as_str()),
        (422, Some("pipeline_invalid"))
    );
    assert_eq!(e["error"]["details"].as_array().unwrap().len(), 1);
    api.stop();
}

#[test]
fn secret_values_never_appear_in_a_response() {
    const SECRET: &str = "uniq-196-secret-value";
    let yaml = "version: 1\nname: s\nblocks:\n  tok:\n    use: core/noop\n    with:\n      token: ${secret:TOK}\n";
    let wd = WorkDir::new();
    wd.write("mallops.yaml", yaml);
    let env = [("MALLOPS_SECRET_TOK", SECRET)];
    let out = std::process::Command::new(BIN)
        .current_dir(wd.path())
        .envs(env)
        .arg("run")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let latest = std::fs::read_to_string(wd.path().join(".mallops/meta/runs/latest.json")).unwrap();
    let latest: Value = serde_json::from_str(&latest).unwrap();
    let id = latest["outputs"]["tok"]["out"].as_str().unwrap().to_owned();

    let api = spawn_read(&wd, &env);
    let mut all = String::new();
    for (method, path, body) in [
        ("GET", "/v1/schema".to_owned(), ""),
        ("GET", "/v1/blocks".to_owned(), ""),
        ("GET", "/v1/pipeline".to_owned(), ""),
        ("POST", "/v1/pipeline/validate".to_owned(), yaml),
        ("GET", format!("/v1/artifacts/{id}"), ""),
        ("GET", "/v1/artifacts/nope".to_owned(), ""),
    ] {
        let (st, text) = api.call(method, &path, body);
        assert!(st == 200 || st == 400, "{path}: {st} {text}");
        all += &text;
    }
    let (st, p) = api.json("GET", "/v1/pipeline", "");
    assert_eq!(st, 200);
    assert!(p["source"].as_str().unwrap().contains("${secret:TOK}"));
    assert!(!all.contains(SECRET), "{all}");
    let (_, out, err) = api.stop();
    assert!(!out.contains(SECRET) && !err.contains(SECRET), "{out}{err}");
}

#[test]
fn env_references_never_read_secrets_or_variables_the_file_does_not_use() {
    let secrets = [
        ("MALLOPS_SECRET_TOK", "uniq-196-env-secret"),
        ("mallops_secret_tok", "uniq-196-lower-secret"),
        ("OTHER_196", "uniq-196-other-var"),
    ];
    let wd = WorkDir::new();
    let used = "version: 1\nname: p\nblocks:\n  a:\n    use: core/noop\n    with:\n      note: ${env:USED_196}\n";
    wd.write("mallops.yaml", used);
    let mut env = vec![("USED_196", "uniq-196-used")];
    env.extend(secrets);
    let api = spawn_read(&wd, &env);
    let join = |name: &str| {
        format!(
            "version: 1\nname: probe\nblocks:\n  j:\n    use: std/join\n    with:\n      \
             on: [\"${{env:{name}}}\", \"${{env:{name}}}\"]\n"
        )
    };
    let leak = |text: &str| secrets.iter().any(|(_, v)| text.contains(v));

    // A name the file does not use, or a secret in any case: 422, no value in the answer.
    for name in [
        "MALLOPS_SECRET_TOK",
        "mallops_secret_tok",
        "OTHER_196",
        "UNSET_196",
    ] {
        let (st, text) = api.call("POST", "/v1/pipeline/validate", &join(name));
        assert_eq!(st, 422, "{name}: {text}");
        assert!(
            text.contains("pipeline_invalid") && !leak(&text),
            "{name}: {text}"
        );
    }
    // A variable the file reads still resolves in the body.
    let body = used.replace("${env:USED_196}", "${env:USED_196}-x");
    assert_eq!(api.call("POST", "/v1/pipeline/validate", &body).0, 200);
    let (st, p) = api.json("GET", "/v1/pipeline", "");
    assert_eq!((st, p["valid"].as_bool()), (200, Some(true)));

    // On-disk files that read a secret: not resolved by the other endpoints either.
    let zeros = "0".repeat(64);
    for name in ["MALLOPS_SECRET_TOK", "mallops_secret_tok"] {
        wd.write("mallops.yaml", &join(name));
        for path in [
            "/v1/pipeline".to_owned(),
            "/v1/triggers".to_owned(),
            format!("/v1/artifacts/{zeros}"),
        ] {
            let (st, text) = api.call("GET", &path, "");
            assert!(st == 200 || st == 422, "{path}: {st} {text}");
            assert!(!leak(&text), "{name} {path}: {text}");
        }
        let (_, text) = api.call("POST", "/v1/pipeline/validate", &join(name));
        assert!(!leak(&text), "{name}: {text}");
    }
    api.stop();
}

// ---- runs, models, deployments (issue #197) ----

const PLAIN: &str = r#"version: 1
name: api-197
lineage: [{ sink: json }]
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  features:
    use: std/preprocess.tabular
    in: { data: raw.dataset }
    with: { target: y, steps: [ { split: { test: 0.25, seed: 1 } } ] }
  model:
    use: std/train.smartcore
    in: { train: features.train }
    with: { algorithm: logistic_regression, target: y }
  package:
    use: std/package
    in: { model: model.model, preprocess: features.transform }
"#;

/// A file that reads a secret variable through `${env:…}`: the API must leave it literal.
const RUNS: &str = concat!(
    "version: 1\nname: api-197\nlineage: [{ sink: json }]\nblocks:\n",
    "  tok: { use: core/noop, with: { note: \"${env:MALLOPS_SECRET_X_197}\" } }\n",
);

/// `Value` as pretty JSON with every id of `ids` and the timestamps replaced by a stable name.
fn redacted(v: &Value, ids: &[&str]) -> String {
    let mut text = pretty(v);
    for (i, id) in ids.iter().enumerate() {
        text = text.replace(id, &format!("RUN{i}"));
    }
    let re = text
        .lines()
        .map(|l| {
            let t = l.trim_start();
            match ["started_at", "registered_at", "at"]
                .iter()
                .find(|k| t.starts_with(&format!("\"{k}\": ")))
            {
                Some(k) => format!(
                    "{}\"{k}\": \"TS\"{}",
                    &l[..l.len() - t.len()],
                    if l.ends_with(',') { "," } else { "" }
                ),
                None => l.to_owned(),
            }
        })
        .collect::<Vec<_>>();
    let text = re.join("\n");
    // Content hashes (artifact ids) may differ between platforms: name them by first appearance.
    let (mut out, mut seen, mut i) = (String::new(), Vec::new(), 0);
    while i < text.len() {
        let hex = text
            .get(i..i + 64)
            .filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()));
        if let Some(h) = hex {
            let n = seen.iter().position(|s| s == &h).unwrap_or_else(|| {
                seen.push(h);
                seen.len() - 1
            });
            out += &format!("ID{n}");
            i += 64;
        } else {
            let c = text[i..].chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
        }
    }
    out
}

fn error(api: &Api, path: &str) -> (u16, String) {
    let (st, e) = api.json("GET", path, "");
    (st, e["error"]["code"].as_str().unwrap().to_owned())
}

#[test]
fn runs_models_and_deployments_return_the_cli_json() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", RUNS);
    let api = spawn_read(&wd, &[("MALLOPS_SECRET_X_197", "never-leaked-197")]);

    // No store yet: empty lists, 404 by id, and nothing is created.
    assert_eq!(
        api.json("GET", "/v1/runs", ""),
        (200, serde_json::json!([]))
    );
    // Models never leave `${env:…}` unset (like `models` in the CLI): 422.
    assert_eq!(error(&api, "/v1/models"), (422, "pipeline_invalid".into()));
    let plain = PLAIN;
    wd.write("d.csv", &common::csv_shift(0.0));
    wd.write("mallops.yaml", plain);
    assert_eq!(
        api.json("GET", "/v1/models", ""),
        (200, serde_json::json!({ "models": [] }))
    );
    assert_eq!(error(&api, "/v1/models/m"), (404, "model_not_found".into()));
    wd.write("mallops.yaml", RUNS);
    assert_eq!(
        api.json("GET", "/v1/deployments", ""),
        (200, serde_json::json!({ "deployments": [] }))
    );
    assert_eq!(error(&api, "/v1/runs/nope"), (404, "run_not_found".into()));
    assert_eq!(
        error(&api, "/v1/runs/compare?a=x&b=y"),
        (404, "run_not_found".into())
    );
    assert!(!wd.path().join(".mallops").exists());

    wd.write("mallops.yaml", plain);
    for _ in 0..2 {
        let out = run_cli(wd.path(), &["run"]);
        assert!(out.status.success(), "{}", stderr(&out));
    }
    let latest = std::fs::read_to_string(wd.path().join(".mallops/meta/runs/latest.json")).unwrap();
    let latest: Value = serde_json::from_str(&latest).unwrap();
    let package = latest["outputs"]["package"]["package"]
        .as_str()
        .unwrap()
        .to_owned();

    // Runs: the file reads an unset variable, which stays literal for `runs`.
    wd.write("mallops.yaml", RUNS);
    let cli = cli_json(&wd, &["runs", "list", "--json"]);
    let (st, list) = api.json("GET", "/v1/runs", "");
    assert_eq!((st, &list), (200, &cli));
    let rows = cli.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let (b, a) = (
        rows[0]["run"].as_str().unwrap(),
        rows[1]["run"].as_str().unwrap(),
    );
    let (st, row) = api.json("GET", &format!("/v1/runs/{a}"), "");
    assert_eq!((st, &row), (200, &rows[1]));
    let cmp = cli_json(&wd, &["runs", "compare", a, b, "--json"]);
    let (st, c) = api.json("GET", &format!("/v1/runs/compare?a={a}&b={b}"), "");
    assert_eq!((st, &c), (200, &cmp));
    assert_snapshot!("api_runs_list", redacted(&list, &[a, b]));
    assert_snapshot!("api_run", redacted(&row, &[a, b]));
    assert_snapshot!("api_runs_compare", redacted(&c, &[a, b]));
    assert_eq!(error(&api, "/v1/runs/nope"), (404, "run_not_found".into()));
    assert_eq!(
        error(&api, &format!("/v1/runs/compare?a={a}&b=nope")),
        (404, "run_not_found".into())
    );
    assert_eq!(
        error(&api, &format!("/v1/runs/compare?a=nope&b={b}")),
        (404, "run_not_found".into())
    );
    assert_eq!(
        error(&api, &format!("/v1/runs/compare?a=&b={b}")),
        (400, "missing_parameter".into())
    );
    assert_eq!(
        error(&api, &format!("/v1/runs/compare?a={a}")),
        (400, "missing_parameter".into())
    );
    assert_eq!(
        error(&api, "/v1/runs/compare"),
        (400, "missing_parameter".into())
    );

    // Models.
    wd.write("mallops.yaml", plain);
    let out = run_cli(
        wd.path(),
        &["models", "register", "m", "--package", &package],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let (st, m) = api.json("GET", "/v1/models", "");
    assert_snapshot!("api_models_list", pretty(&m));
    assert_eq!(
        (st, &m),
        (200, &cli_json(&wd, &["models", "list", "--json"]))
    );
    let (st, m) = api.json("GET", "/v1/models/m", "");
    assert_eq!(
        (st, &m),
        (200, &cli_json(&wd, &["models", "show", "m", "--json"]))
    );
    assert_snapshot!("api_model", redacted(&m, &[a, b]));
    assert_eq!(
        error(&api, "/v1/models/other"),
        (404, "model_not_found".into())
    );
    assert_eq!(
        error(&api, "/v1/models/..%2Fx"),
        (400, "invalid_model_name".into())
    );

    // Deployments: the records of the state directory, not the pipeline file.
    let rec = r#"{"target":"local","name":"d","package":"p","endpoint":"http://127.0.0.1:1","pid":2147483000}"#;
    wd.write(".mallops-deploy/d.json", rec);
    let cli = cli_json(&wd, &["deploy", "list", "--json"]);
    let (st, d) = api.json("GET", "/v1/deployments", "");
    assert_eq!((st, &d), (200, &cli));
    assert_snapshot!("api_deployments", pretty(&d));

    // A pipeline that fails to load: 422 where the CLI fails; secrets stay out of every body.
    wd.write(
        "mallops.yaml",
        &PLAIN.replace("lineage: [{ sink: json }]", "store: { kind: memory }"),
    );
    for path in ["/v1/runs", "/v1/models"] {
        assert_eq!(
            error(&api, path),
            (422, "store_not_persistent".into()),
            "{path}"
        );
    }
    let (_, text) = api.call("GET", "/v1/models", "");
    assert!(text.contains("needs a persistent store"), "{text}");
    let cfg = |lineage: &str, store: &str| {
        PLAIN.replace("lineage: [{ sink: json }]", &format!("{lineage}\n{store}"))
    };
    wd.write("mallops.yaml", &cfg("lineage: off", ""));
    assert_eq!(
        error(&api, "/v1/runs"),
        (422, "lineage_not_configured".into())
    );
    wd.write(
        "mallops.yaml",
        &cfg("lineage: [{ sink: json }]", "store: { kind: s3 }"),
    );
    assert_eq!(error(&api, "/v1/runs"), (422, "pipeline_invalid".into()));
    assert_eq!(error(&api, "/v1/runs/x"), (422, "pipeline_invalid".into()));
    wd.write("mallops.yaml", RUNS);
    let (st, text) = api.call("GET", "/v1/runs", "");
    assert_eq!(st, 200);
    assert!(!text.contains("never-leaked-197"), "{text}");
    api.stop();
}

#[test]
fn serves_a_static_client_outside_v1() {
    let wd = WorkDir::new();
    let dir = wd.path().join("ui");
    std::fs::create_dir_all(dir.join("assets")).unwrap();
    std::fs::write(dir.join("index.html"), "<p>index</p>").unwrap();
    std::fs::write(dir.join("assets/app.js"), "let a=1").unwrap();
    std::fs::write(wd.path().join("secret.txt"), "secret").unwrap();
    std::fs::write(dir.join("a b.txt"), "spaced").unwrap();
    std::fs::write(dir.join("LICENSE"), "terms").unwrap();
    std::fs::create_dir_all(wd.path().join("ext")).unwrap();
    std::fs::write(wd.path().join("ext/passwd"), "secret").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(wd.path().join("secret.txt"), dir.join("leak.txt")).unwrap();
        symlink(wd.path().join("ext"), dir.join("ext")).unwrap();
    }
    let api = spawn_api(
        &wd,
        &["--token-secret", "API_TOKEN", "--static-dir", "ui"],
        &[("MALLOPS_SECRET_API_TOKEN", TOKEN)],
    );

    // A file, without token, with its Content-Type; `/` and unknown paths get index.html.
    let res = api.req("GET", "/assets/app.js", "");
    assert_eq!(status(&res), "200", "{res}");
    assert!(has(&res, "content-type: text/javascript"), "{res}");
    assert!(res.ends_with("let a=1"), "{res}");
    for p in ["/", "/runs/42", "/assets"] {
        let res = api.req("GET", p, "");
        assert_eq!(status(&res), "200", "{p}: {res}");
        assert!(has(&res, "content-type: text/html"), "{res}");
        assert!(res.ends_with("<p>index</p>"), "{res}");
    }
    let res = api.req("GET", "/LICENSE", "");
    assert_eq!(status(&res), "200", "{res}");
    assert!(has(&res, "content-type: application/octet-stream"), "{res}");
    assert!(res.ends_with("terms"), "{res}");
    let res = api.req("GET", "/a%20b.txt", "");
    assert!(res.ends_with("spaced"), "{res}");
    // HEAD: same headers, no body; `/v1` HEAD still needs the token.
    let res = api.req("HEAD", "/assets/app.js", "");
    assert_eq!(status(&res), "200", "{res}");
    assert!(res.ends_with("\r\n\r\n"), "{res}");
    assert_eq!(status(&api.req("HEAD", "/v1/health", "")), "401");
    // `//v1/health` is not `/v1`: the client, never the API.
    let res = api.req("GET", "//v1/health", "");
    assert!(res.ends_with("<p>index</p>"), "{res}");
    // Only GET/HEAD are static; the Host check still applies.
    assert_eq!(status(&api.req("POST", "/", "")), "401");
    let res = api.req("GET", "/", "Host: evil.test\r\n");
    assert_eq!(error_code(&res), "host_not_allowed");

    // `/v1` is unchanged.
    let res = api.req("GET", "/v1/nope", "");
    assert_eq!(status(&res), "401", "{res}");
    assert_eq!(status(&api.req("GET", "/v1", "")), "401");
    assert_eq!(status(&api.req("GET", "/v1/health", "")), "401");
    assert_eq!(api.call("GET", "/v1/health", "").0, 200);
    let (code, body) = api.call("GET", "/v1/nope", "");
    assert_eq!(code, 404, "{body}");
    assert!(body.contains("\"not_found\""), "{body}");

    // Traversal and symlink escape.
    for p in [
        "/../secret.txt",
        "/%2e%2e/secret.txt",
        "/%2E%2E%2Fsecret.txt",
        "/%+a",
    ] {
        let res = api.req("GET", p, "");
        assert_eq!(status(&res), "404", "{p}: {res}");
        assert!(!res.contains("secret"), "{res}");
    }
    #[cfg(unix)]
    {
        let res = api.req("GET", "/leak.txt", "");
        assert_eq!(status(&res), "404", "{res}");
        assert!(!res.contains("secret"), "{res}");
        // A symlink to an outside directory: existing or missing target, both 404.
        for p in ["/ext/passwd", "/ext/missing"] {
            let res = api.req("GET", p, "");
            assert_eq!(status(&res), "404", "{p}: {res}");
            assert!(!res.contains("secret"), "{res}");
        }
    }
    api.stop();
}

#[test]
fn rejects_a_missing_static_dir_and_does_not_serve_without_the_flag() {
    let wd = WorkDir::new();
    let out = Command::new(BIN)
        .current_dir(wd.path())
        .args(["api", "--port", "0", "--static-dir", "nope"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--static-dir"));

    std::fs::write(wd.path().join("file"), "x").unwrap();
    let out = Command::new(BIN)
        .current_dir(wd.path())
        .args(["api", "--port", "0", "--static-dir", "file"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not a directory"));

    let api = spawn_read(&wd, &[]);
    assert_eq!(status(&api.req("GET", "/", "")), "401");
    assert_eq!(api.call("GET", "/", "").0, 404);
    api.stop();

    // A directory without index.html: unknown paths are 404.
    std::fs::create_dir_all(wd.path().join("empty")).unwrap();
    let api = spawn_api(&wd, &["--static-dir", "empty"], &[]);
    assert_eq!(status(&api.req("GET", "/anything", "")), "404");
    api.stop();
}

#[test]
fn schema_api_is_snapshotted_and_every_endpoint_needs_the_token() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_read(&wd, &[]);
    let (st, doc) = api.json("GET", "/v1/schema/api", "");
    assert_eq!(st, 200);
    assert_snapshot!("api_schema_api", pretty(&doc));
    let (st, health) = api.json("GET", "/v1/health", "");
    assert_eq!((st, health["status"].as_str()), (200, Some("ok")));
    let (st, blocks) = api.json("GET", "/v1/blocks", "");
    assert_eq!(
        (st, &blocks),
        (200, &cli_json(&wd, &["blocks", "list", "--json"]))
    );
    for e in doc["endpoints"].as_array().unwrap() {
        let path = e["path"]
            .as_str()
            .unwrap()
            .replace("{id}", "x")
            .replace("{name}", "x")
            .replace("{n}", "1");
        let res = api.req(e["method"].as_str().unwrap(), &path, "");
        assert_eq!(status(&res), "401", "{path}: {res}");
    }
    api.stop();
}

#[test]
fn secrets_report_names_and_status_never_values() {
    const VALUE: &str = "uniq-229-secret-value";
    let yaml = "version: 1\nname: s\nlineage:\n  - sink: json\n  - sink: openlineage\n    with: { api_key_secret: SET_ONE }\n\
                blocks:\n  train:\n    use: core/noop\n    with:\n      token: ${secret:SET_ONE}\n      \
                headers: [\"Bearer ${secret:EMPTY_ONE}:${secret:SET_ONE}\", { k: \"${secret:MISSING_ONE}\" }]\n      secrets: [MISSING_ONE]\n      note: ${env:EVIL_229}\n";
    let wd = WorkDir::new();
    wd.write("mallops.yaml", yaml);
    let env = [
        ("MALLOPS_SECRET_SET_ONE", VALUE),
        ("MALLOPS_SECRET_EMPTY_ONE", ""),
        // An env value that looks like a reference is never read: EVIL must not show up.
        ("EVIL_229", "${secret:EVIL}"),
    ];
    let api = spawn_read(&wd, &env);
    let (st, text) = api.call("GET", "/v1/secrets", "");
    assert!(!text.contains("EVIL"), "{text}");
    assert_eq!(st, 200, "{text}");
    assert!(!text.contains(VALUE), "{text}");
    let v: Value = serde_json::from_str(&text).unwrap();
    let set: Vec<_> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r["name"].as_str().unwrap(), r["set"].as_bool().unwrap()))
        .collect();
    assert_eq!(
        set,
        [
            ("EMPTY_ONE", false),
            ("MISSING_ONE", false),
            ("SET_ONE", true)
        ]
    );
    assert_snapshot!("api_secrets", pretty(&v));
    let (ok, out, err) = api.stop();
    assert!(
        ok && !out.contains(VALUE) && !err.contains(VALUE),
        "{out}{err}"
    );
}

// ---- write endpoints (issue #200) ----

/// `mallops api --allow-write` on the `mallops.yaml` of `wd`.
fn spawn_write(wd: &WorkDir) -> Api {
    let env = [("MALLOPS_SECRET_API_TOKEN", TOKEN)];
    spawn_api(wd, &["--token-secret", "API_TOKEN", "--allow-write"], &env)
}

#[test]
fn every_write_route_is_forbidden_without_allow_write() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_read(&wd, &[]);
    for (method, path) in [
        ("PUT", "/v1/pipeline"),
        ("POST", "/v1/models/m/versions"),
        ("POST", "/v1/models/m/versions/1/stage"),
        ("POST", "/v1/deployments/d/stop"),
        ("POST", "/v1/runs"),
        ("POST", "/v1/runs/x/cancel"),
    ] {
        let (st, e) = api.json(method, path, "");
        assert_eq!(
            (st, e["error"]["code"].as_str()),
            (403, Some("write_disabled")),
            "{method} {path}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(wd.path().join("mallops.yaml")).unwrap(),
        VALID
    );
    api.stop();
}

#[test]
fn put_pipeline_needs_the_current_hash_and_a_valid_body() {
    let wd = WorkDir::new();
    let file = wd.write("mallops.yaml", VALID);
    let api = spawn_write(&wd);
    let hash = |api: &Api| {
        api.json("GET", "/v1/pipeline", "").1["hash"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let put = |api: &Api, h: &str, body: &str| {
        let text = api.call_with("PUT", "/v1/pipeline", h, body.as_bytes());
        (text.0, serde_json::from_str::<Value>(&text.1).unwrap())
    };
    let h0 = hash(&api);
    let v2 = VALID.replace("name: hello", "name: renamed");
    let v3 = VALID.replace("name: hello", "name: third");

    let (st, e) = put(&api, "", &v2);
    assert_eq!(
        (st, e["error"]["code"].as_str()),
        (400, Some("if_match_required"))
    );

    // Invalid: 422 like validate, and the file is untouched.
    let (st, e) = put(&api, &format!("If-Match: {h0}\r\n"), INVALID);
    assert_eq!(
        (st, e["error"]["code"].as_str()),
        (422, Some("pipeline_invalid"))
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), VALID);

    // The hash, quoted or not.
    let (st, r) = put(&api, &format!("If-Match: \"{h0}\"\r\n"), &v2);
    assert_eq!(st, 200, "{r}");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), v2);
    let (_, got) = api.json("GET", "/v1/pipeline", "");
    assert_eq!(r, got);
    assert_snapshot!("api_pipeline_put", pretty(&r));

    // Stale hash: someone else wrote in between.
    let (st, e) = put(&api, &format!("If-Match: {h0}\r\n"), &v3);
    assert_eq!(
        (st, e["error"]["code"].as_str()),
        (409, Some("pipeline_changed"))
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), v2);
    let (st, _) = put(&api, &format!("If-Match: {}\r\n", hash(&api)), &v3);
    assert_eq!(st, 200);
    assert_eq!(std::fs::read_to_string(&file).unwrap(), v3);

    // No temporary file is left behind.
    let names: Vec<_> = std::fs::read_dir(wd.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["mallops.yaml"]);
    api.stop();
}

#[test]
fn register_and_promote_are_visible_through_the_model_endpoint_and_stop_needs_a_deployment() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", PLAIN);
    wd.write("d.csv", &common::csv_shift(0.0));
    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let latest = std::fs::read_to_string(wd.path().join(".mallops/meta/runs/latest.json")).unwrap();
    let latest: Value = serde_json::from_str(&latest).unwrap();
    let package = latest["outputs"]["package"]["package"]
        .as_str()
        .unwrap()
        .to_owned();
    let run = latest["run"].as_str().unwrap().to_owned();
    let api = spawn_write(&wd);
    let code = |r: &(u16, Value)| (r.0, r.1["error"]["code"].as_str().unwrap_or("").to_owned());
    let post = |path: &str, body: &str| api.json("POST", path, body);

    // No `serve:` section and no package given: nothing to register.
    assert_eq!(
        code(&post("/v1/models/m/versions", "")),
        (422, "package_unresolved".into())
    );
    assert_eq!(
        code(&post("/v1/models/M!/versions", "{}")),
        (400, "invalid_model_name".into())
    );
    assert_eq!(
        code(&post("/v1/models/m/versions", "{\"package\":\"zz\"}")),
        (400, "invalid_artifact_id".into())
    );
    assert_eq!(
        code(&post("/v1/models/m/versions", "{\"run\":\"zz\"}")),
        (400, "invalid_run_id".into())
    );
    assert_eq!(
        code(&post("/v1/models/m/versions", "{")),
        (400, "invalid_body".into())
    );
    let missing = "0".repeat(64);
    assert_eq!(
        code(&post(
            "/v1/models/m/versions",
            &format!("{{\"package\":\"{missing}\"}}")
        )),
        (404, "package_not_found".into())
    );

    let (st, v) = post(
        "/v1/models/m/versions",
        &format!("{{\"package\":\"{package}\"}}"),
    );
    assert_eq!(
        (st, v["version"].as_u64(), v["run"].as_str()),
        (201, Some(1), Some(run.as_str())),
        "{v}"
    );
    assert_snapshot!("api_model_registered", redacted(&v, &[&package, &run]));
    let (st, v) = post(
        "/v1/models/m/versions",
        &format!("{{\"package\":\"{package}\",\"run\":\"{run}\"}}"),
    );
    assert_eq!((st, v["version"].as_u64()), (201, Some(2)));

    assert_eq!(
        code(&post(
            "/v1/models/m/versions/9/stage",
            "{\"stage\":\"production\"}"
        )),
        (404, "version_not_found".into())
    );
    assert_eq!(
        code(&post(
            "/v1/models/m/versions/x/stage",
            "{\"stage\":\"production\"}"
        )),
        (400, "invalid_version".into())
    );
    assert_eq!(
        code(&post(
            "/v1/models/m/versions/1/stage",
            "{\"stage\":\"best\"}"
        )),
        (400, "invalid_stage".into())
    );
    assert_eq!(
        code(&post("/v1/models/m/versions/1/stage", "")),
        (400, "invalid_body".into())
    );
    let (st, m) = post(
        "/v1/models/m/versions/2/stage",
        "{\"stage\":\"production\"}",
    );
    assert_eq!(st, 200, "{m}");
    let (_, shown) = api.json("GET", "/v1/models/m", "");
    assert_eq!(m, shown);
    assert_eq!(shown["production"]["number"], 2);
    assert_eq!(shown["versions"].as_array().unwrap().len(), 2);
    assert_eq!(m, cli_json(&wd, &["models", "show", "m", "--json"]));
    assert_eq!(
        code(&post(
            "/v1/models/other/versions/1/stage",
            "{\"stage\":\"staging\"}"
        )),
        (404, "version_not_found".into())
    );

    assert_eq!(
        code(&post("/v1/deployments/nope/stop", "")),
        (404, "deployment_not_found".into())
    );
    assert_eq!(
        code(&post("/v1/deployments/BAD!/stop", "")),
        (400, "invalid_deployment_name".into())
    );
    api.stop();
}

#[test]
fn put_pipeline_reads_only_the_variables_the_file_uses_and_never_secrets() {
    let secrets = [
        ("MALLOPS_SECRET_TOK", "uniq-200-env-secret"),
        ("OTHER_200", "uniq-200-other-var"),
    ];
    let wd = WorkDir::new();
    let used = "version: 1\nname: p\nblocks:\n  a:\n    use: core/noop\n    with:\n      note: ${env:USED_200}\n";
    let file = wd.write("mallops.yaml", used);
    let api = {
        let mut env = vec![
            ("MALLOPS_SECRET_API_TOKEN", TOKEN),
            ("USED_200", "uniq-200-used"),
        ];
        env.extend(secrets);
        spawn_api(&wd, &["--token-secret", "API_TOKEN", "--allow-write"], &env)
    };
    let hash = |api: &Api| {
        api.json("GET", "/v1/pipeline", "").1["hash"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let put = |body: &str| {
        let h = format!("If-Match: {}\r\n", hash(&api));
        api.call_with("PUT", "/v1/pipeline", &h, body.as_bytes())
    };
    let join = |name: &str| {
        format!(
            "version: 1\nname: probe\nblocks:\n  j:\n    use: std/join\n    with:\n      \
             on: [\"${{env:{name}}}\", \"${{env:{name}}}\"]\n"
        )
    };
    for name in ["MALLOPS_SECRET_TOK", "OTHER_200", "UNSET_200"] {
        let (st, text) = put(&join(name));
        assert_eq!(st, 422, "{name}: {text}");
        assert!(text.contains("pipeline_invalid"), "{name}: {text}");
        assert!(
            secrets.iter().all(|(_, v)| !text.contains(v)),
            "{name}: {text}"
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), used);
    }
    let body = used.replace("${env:USED_200}", "${env:USED_200}-x");
    let (st, text) = put(&body);
    assert_eq!(st, 200, "{text}");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), body);
    api.stop();
}

/// ADR-0024 D14: a variable of a block that is not in `build` is not resolved, so a first write
/// could add it unused and a second one could move it to `build`.
#[test]
fn api_refuses_a_new_env_name_even_in_a_block_that_is_not_used() {
    let wd = WorkDir::new();
    let used = "version: 1\nname: p\nblocks:\n  a:\n    use: core/noop\n    with:\n      \
                note: ${env:USED_282}\nbuild:\n  a: {}\n";
    let file = wd.write("mallops.yaml", used);
    let env = [
        ("MALLOPS_SECRET_API_TOKEN", TOKEN),
        ("USED_282", "uniq-282-used"),
        ("OTHER_282", "uniq-282-other"),
    ];
    let api = spawn_api(&wd, &["--token-secret", "API_TOKEN", "--allow-write"], &env);
    let put = |body: &str| {
        let (_, p) = api.json("GET", "/v1/pipeline", "");
        let h = format!("If-Match: {}\r\n", p["hash"].as_str().unwrap());
        api.call_with("PUT", "/v1/pipeline", &h, body.as_bytes())
    };
    let add = |name: &str| {
        used.replace(
            "build:\n",
            &format!("  b: {{ use: core/noop, with: {{ note: \"${{env:{name}}}\" }} }}\nbuild:\n"),
        )
    };
    for name in ["OTHER_282", "UNSET_282", "MALLOPS_SECRET_282"] {
        let unused = add(name);
        for (st, text) in [
            put(&unused),
            put(&format!("{unused}  b: {{}}\n")),
            api.call("POST", "/v1/pipeline/validate", &unused),
        ] {
            assert_eq!(st, 422, "{name}: {text}");
            assert!(text.contains("pipeline_invalid"), "{name}: {text}");
            assert!(!text.contains("uniq-282-other"), "{name}: {text}");
        }
        assert_eq!(std::fs::read_to_string(&file).unwrap(), used);
    }

    // A name the file already has stays accepted, also in a block that is not used.
    let same = add("USED_282");
    let (st, text) = put(&same);
    assert_eq!(st, 200, "{text}");
    let (st, v) = api.json("POST", "/v1/pipeline/validate", &same);
    assert_eq!(
        (st, &v["warnings"][0]["path"]),
        (200, &"blocks.b".into()),
        "{v}"
    );
    api.stop();
}

#[test]
fn stopping_a_stale_deployment_removes_its_record() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let rec = r#"{"target":"local","name":"d","package":"p","endpoint":"http://127.0.0.1:1","pid":2147483000}"#;
    let record = wd.write(".mallops-deploy/d.json", rec);
    let api = spawn_write(&wd);
    let (st, v) = api.json("POST", "/v1/deployments/d/stop", "");
    assert_eq!((st, v["name"].as_str()), (200, Some("d")), "{v}");
    assert!(!record.exists());
    assert_snapshot!("api_deployment_stop", pretty(&v));
    assert_eq!(api.json("POST", "/v1/deployments/d/stop", "").0, 404);
    api.stop();
}

// ---- project files (issue #272) ----

/// `mallops api --files` (no `--allow-write`) on the `mallops.yaml` of `wd`.
fn spawn_files(wd: &WorkDir) -> Api {
    let env = [("MALLOPS_SECRET_API_TOKEN", TOKEN)];
    spawn_api(wd, &["--token-secret", "API_TOKEN", "--files"], &env)
}

/// `(status, error code or null, body)` of `GET /v1/files<rest>`.
fn files(api: &Api, rest: &str) -> (u16, Value, Value) {
    let (st, v) = api.json("GET", &format!("/v1/files{rest}"), "");
    (st, v["error"]["code"].clone(), v)
}

fn names(api: &Api, path: &str) -> Vec<String> {
    let (st, _, v) = files(api, &format!("?path={path}"));
    assert_eq!(st, 200, "{v}");
    v["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap().to_owned())
        .collect()
}

const FILES_YAML: &str = "version: 1\nname: f\nstore: { path: var/cas }\nlineage: [{ sink: sqlite, with: { path: lineage.db } }]\nblocks: {}\n";

#[test]
fn project_files_need_the_flag_and_are_listed_and_read() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", FILES_YAML);
    wd.write("scripts/train.py", "print(1)\n");
    wd.write("a b+c.txt", "x");
    let api = spawn_read(&wd, &[]);
    for rest in ["", "?path=scripts", "/content?path=mallops.yaml"] {
        let (st, code, _) = files(&api, rest);
        assert_eq!((st, code.as_str()), (403, Some("files_disabled")), "{rest}");
        let res = api.req("GET", &format!("/v1/files{rest}"), "");
        assert_eq!(status(&res), "401", "{rest}: {res}");
    }
    api.stop();

    let api = spawn_files(&wd);
    let (st, _, root) = files(&api, "");
    assert_eq!(st, 200, "{root}");
    assert_eq!(
        root,
        serde_json::json!({
            "path": "",
            "truncated": false,
            "entries": [
                { "name": "scripts", "kind": "directory", "size": null },
                { "name": "a b+c.txt", "kind": "file", "size": 1 },
                { "name": "mallops.yaml", "kind": "file", "size": FILES_YAML.len() },
            ],
        })
    );
    assert_eq!(names(&api, "scripts"), ["train.py"]);
    let (st, _, v) = files(&api, "/content?path=scripts%2Ftrain.py");
    assert_eq!(st, 200, "{v}");
    let pipeline = files(&api, "/content?path=mallops.yaml").2;
    assert_eq!(pipeline["content"], FILES_YAML);
    assert_eq!(
        pipeline["hash"],
        api.json("GET", "/v1/pipeline", "").1["hash"]
    );
    assert_eq!(v["path"], "scripts/train.py");
    assert_eq!(v["content"], "print(1)\n");
    assert_eq!(files(&api, "/content?path=a+b%2Bc.txt").2["content"], "x");

    for (rest, st, code) in [
        ("?path=mallops.yaml", 409, "not_a_directory"),
        ("/content?path=scripts", 409, "not_a_file"),
        ("?path=nope", 404, "file_not_found"),
        ("/content?path=nope", 404, "file_not_found"),
        ("/content?path=mallops.yaml%2Fx", 404, "file_not_found"),
        // Encoded twice: a literal `%2e%2e`, which is not there.
        ("/content?path=%252e%252e", 404, "file_not_found"),
        ("/content", 400, "invalid_path"),
        ("/content?path=", 400, "invalid_path"),
    ] {
        let (got, got_code, _) = files(&api, rest);
        assert_eq!((got, got_code.as_str()), (st, Some(code)), "{rest}");
    }
    for bad in [
        "..",
        "%2e%2e",
        "scripts%2F..%2F..%2Fx",
        "%2Fetc%2Fpasswd",
        "C:%5Cwindows",
        "C:/windows",
        "scripts%5Ctrain.py",
        "a%00b",
        "scripts%2F",
        ".%2Fmallops.yaml",
        "%ff",
        "%zz",
    ] {
        for rest in [format!("?path={bad}"), format!("/content?path={bad}")] {
            let (st, code, _) = files(&api, &rest);
            assert_eq!((st, code.as_str()), (400, Some("invalid_path")), "{rest}");
        }
    }
    api.stop();
}

#[test]
fn excluded_project_files_look_missing() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", FILES_YAML);
    for f in [
        ".env",
        ".git/config",
        "scripts/.hidden",
        "server.PEM",
        "a.key",
        "a.p12",
        "a.Pfx",
        "var/cas/x",
        "lineage.db",
        "lineage.db-wal",
        "lineage.db-shm",
        "lineage.db-journal",
    ] {
        wd.write(f, "secret");
    }
    let api = spawn_files(&wd);
    assert_eq!(names(&api, ""), ["scripts", "var", "mallops.yaml"]);
    assert_eq!(names(&api, "scripts"), [""; 0]);
    assert_eq!(names(&api, "var"), [""; 0]);
    let missing = files(&api, "/content?path=nope").2;
    for f in [
        ".env",
        ".ENV",
        ".git/config",
        ".GIT/config",
        "scripts/.hidden",
        "server.PEM",
        "a.key",
        "a.p12",
        "a.Pfx",
        "var/cas",
        "var/cas/x",
        "var/CAS/x",
        "var/cas/not-there",
        "lineage.db",
        "LINEAGE.DB",
        "lineage.db-wal",
        "lineage.db-shm",
        "lineage.db-journal",
    ] {
        let (st, _, v) = files(&api, &format!("/content?path={f}"));
        assert_eq!((st, &v), (404, &missing), "{f}");
    }
    for dir in [".git", "var/cas"] {
        assert_eq!(files(&api, &format!("?path={dir}")).0, 404, "{dir}");
    }
    api.stop();
}

#[test]
fn project_files_over_the_limit_or_not_text_are_not_opened() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    wd.write("max.txt", &"a".repeat(1 << 20));
    wd.write("big.txt", &"a".repeat((1 << 20) + 1));
    std::fs::write(wd.path().join("model.bin"), [0xff, 0xfe]).unwrap();
    let api = spawn_files(&wd);
    assert_eq!(files(&api, "/content?path=max.txt").0, 200);
    for (name, st, code) in [
        ("big.txt", 413, "file_too_large"),
        ("model.bin", 415, "not_text"),
    ] {
        let (got, got_code, _) = files(&api, &format!("/content?path={name}"));
        assert_eq!((got, got_code.as_str()), (st, Some(code)), "{name}");
    }
    assert_eq!(
        names(&api, ""),
        ["big.txt", "mallops.yaml", "max.txt", "model.bin"]
    );

    // The store is unknown: nothing is served, and no path of the machine is told.
    for yaml in [
        "version: [",
        "version: 1\nname: p\nstore: { path: \"${env:UNSET_272}\" }\nblocks: {}\n",
    ] {
        wd.write("mallops.yaml", yaml);
        for rest in ["", "/content?path=max.txt"] {
            let (st, code, v) = files(&api, rest);
            assert_eq!(
                (st, code.as_str()),
                (422, Some("pipeline_invalid")),
                "{yaml}"
            );
            let dir = wd.path().file_name().unwrap().to_str().unwrap();
            assert!(!v.to_string().contains(dir), "{v}");
        }
    }
    api.stop();
}

#[test]
fn project_files_never_follow_links() {
    use std::os::unix::fs::symlink;

    let outside = WorkDir::new();
    outside.write("secret.txt", "secret");
    let wd = WorkDir::new();
    wd.write("mallops.yaml", FILES_YAML);
    wd.write("data/x.csv", "x");
    wd.write("var/cas/x", "secret");
    let root = wd.path();
    symlink(outside.path().join("secret.txt"), root.join("out-file")).unwrap();
    symlink(outside.path(), root.join("out-dir")).unwrap();
    symlink(root.join("data/x.csv"), root.join("in-file")).unwrap();
    symlink(root.join("data"), root.join("in-dir")).unwrap();
    symlink(root.join("nope"), root.join("dangling")).unwrap();
    // A hard link to an excluded path is the same file.
    std::fs::write(root.join("lineage.db"), "secret").unwrap();
    std::fs::hard_link(root.join("lineage.db"), root.join("db-copy")).unwrap();
    let _socket = std::os::unix::net::UnixListener::bind(root.join("sock")).unwrap();
    let api = spawn_files(&wd);
    assert_eq!(names(&api, ""), ["data", "var", "mallops.yaml"]);
    for path in [
        "out-file",
        "out-dir/secret.txt",
        "in-file",
        "in-dir/x.csv",
        "dangling",
        "db-copy",
        "sock",
    ] {
        let (st, code, _) = files(&api, &format!("/content?path={path}"));
        assert_eq!((st, code.as_str()), (404, Some("file_not_found")), "{path}");
    }
    for dir in ["out-dir", "in-dir"] {
        assert_eq!(files(&api, &format!("?path={dir}")).0, 404, "{dir}");
    }
    api.stop();
}

/// `mallops api --files --allow-write` on the `mallops.yaml` of `wd`.
fn spawn_file_writes(wd: &WorkDir) -> Api {
    let env = [("MALLOPS_SECRET_API_TOKEN", TOKEN)];
    let args = ["--token-secret", "API_TOKEN", "--files", "--allow-write"];
    spawn_api(wd, &args, &env)
}

const CREATE: &str = "If-None-Match: *\r\n";

fn if_match(content: &str) -> String {
    let hash = mallops_core::Digest::hash(content.as_bytes()).to_hex();
    format!("If-Match: \"{hash}\"\r\n")
}

/// `(status, error code or empty)` of `method` on the content of `path`.
fn change(api: &Api, method: &str, path: &str, headers: &str, body: &[u8]) -> (u16, String) {
    let url = format!("/v1/files/content?path={path}");
    let (st, text) = api.call_with(method, &url, headers, body);
    let v: Value = serde_json::from_str(&text).unwrap_or_default();
    (st, v["error"]["code"].as_str().unwrap_or("").to_owned())
}

/// Every file of `dir`, links not followed, as paths relative to it.
fn tree(dir: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                stack.push(e.path());
            }
            let p = e.path();
            out.push(p.strip_prefix(dir).unwrap().to_str().unwrap().to_owned());
        }
    }
    out.sort();
    out
}

fn expect(got: (u16, String), st: u16, code: &str, what: &str) {
    assert_eq!(got, (st, code.to_owned()), "{what}");
}

#[test]
fn project_files_are_created_replaced_and_deleted() {
    use std::os::unix::fs::PermissionsExt as _;

    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    for (spawn, code) in [
        (
            spawn_read as fn(&WorkDir, &[(&str, &str)]) -> Api,
            "files_disabled",
        ),
        (|wd, _| spawn_write(wd), "files_disabled"),
        (|wd, _| spawn_files(wd), "write_disabled"),
    ] {
        let api = spawn(&wd, &[]);
        for method in ["PUT", "DELETE"] {
            expect(change(&api, method, "a", CREATE, b"x"), 403, code, method);
        }
        api.stop();
    }

    let api = spawn_file_writes(&wd);
    let read = |p: &str| std::fs::read_to_string(wd.path().join(p)).unwrap();
    let (st, text) = api.call_with(
        "PUT",
        "/v1/files/content?path=a%2Fb%2Frun.sh",
        CREATE,
        b"one",
    );
    let v: Value = serde_json::from_str(&text).unwrap();
    assert_eq!((st, v["path"].as_str()), (201, Some("a/b/run.sh")), "{v}");
    let hash = mallops_core::Digest::hash(b"one").to_hex();
    assert_eq!(v["hash"], hash.as_str());
    assert_eq!(read("a/b/run.sh"), "one");
    for path in ["a/b/run.sh", "a/b"] {
        expect(
            change(&api, "PUT", path, CREATE, b"x"),
            409,
            "file_exists",
            path,
        );
    }

    let script = wd.path().join("a/b/run.sh");
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o751)).unwrap();
    let (st, text) = api.call_with(
        "PUT",
        "/v1/files/content?path=a/b/run.sh",
        &if_match("one"),
        b"two",
    );
    assert_eq!(st, 200, "{text}");
    assert_eq!(read("a/b/run.sh"), "two");
    let mode = std::fs::metadata(&script).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o751);

    // Changed on disk since it was read: nothing is overwritten.
    std::fs::write(&script, "disk").unwrap();
    for method in ["PUT", "DELETE"] {
        let got = change(&api, method, "a/b/run.sh", &if_match("two"), b"x");
        expect(got, 409, "file_changed", method);
    }
    assert_eq!(read("a/b/run.sh"), "disk");

    for (method, headers) in [
        ("PUT", String::new()),
        ("PUT", format!("{CREATE}{}", if_match("disk"))),
        ("PUT", "If-None-Match: abc\r\n".to_owned()),
        ("DELETE", String::new()),
    ] {
        let got = change(&api, method, "a/b/run.sh", &headers, b"x");
        expect(got, 400, "if_match_required", &headers);
    }
    for method in ["PUT", "DELETE"] {
        let m = if_match("disk");
        expect(
            change(&api, method, "nope", &m, b"x"),
            404,
            "file_not_found",
            method,
        );
        for bad in ["", "..%2Fx", "%2Ftmp%2Fx"] {
            expect(
                change(&api, method, bad, CREATE, b"x"),
                400,
                "invalid_path",
                bad,
            );
        }
    }
    let got = change(&api, "PUT", "a", &if_match("x"), b"x");
    expect(got, 409, "not_a_file", "a");
    let max = vec![b'a'; 1 << 20];
    expect(change(&api, "PUT", "max", CREATE, &max), 201, "", "max");
    let big = vec![b'a'; (1 << 20) + 1];

    // What has no hash stays: not text, or too large.
    std::fs::write(wd.path().join("bin"), [0xff]).unwrap();
    std::fs::write(wd.path().join("big"), &big).unwrap();
    for (path, st, code) in [("bin", 415, "not_text"), ("big", 413, "file_too_large")] {
        for method in ["PUT", "DELETE"] {
            expect(
                change(&api, method, path, &if_match("x"), b"x"),
                st,
                code,
                path,
            );
        }
        assert!(wd.path().join(path).exists(), "{path}");
    }

    expect(
        change(&api, "DELETE", "a", "", b""),
        409,
        "directory_not_empty",
        "a",
    );
    let got = change(&api, "DELETE", "a/b/run.sh", &if_match("disk"), b"");
    expect(got, 204, "", "file");
    for dir in ["a/b", "a"] {
        expect(change(&api, "DELETE", dir, "", b""), 204, "", dir);
    }
    // No temporary file, after successes and errors.
    assert_eq!(tree(wd.path()), ["big", "bin", "mallops.yaml", "max"]);

    // Two creations at once: one wins.
    let both = std::thread::scope(|s| {
        let put = || change(&api, "PUT", "race/f", CREATE, b"x").0;
        let (a, b) = (s.spawn(put), s.spawn(put));
        let mut both = [a.join().unwrap(), b.join().unwrap()];
        both.sort_unstable();
        both
    });
    assert_eq!(both, [201, 409]);
    api.stop();
}

#[test]
fn excluded_files_links_and_the_pipeline_are_never_written() {
    use std::os::unix::fs::symlink;

    let outside = WorkDir::new();
    outside.write("secret.txt", "secret");
    let wd = WorkDir::new();
    // The pipeline file is a link to a file of the project.
    wd.write("real/pipeline.yaml", FILES_YAML);
    let root = wd.path();
    symlink(root.join("real/pipeline.yaml"), root.join("mallops.yaml")).unwrap();
    wd.write(".env", "secret");
    wd.write("lineage.db", "secret");
    wd.write("data/x.csv", "secret");
    symlink(outside.path().join("secret.txt"), root.join("out-file")).unwrap();
    symlink(outside.path(), root.join("out-dir")).unwrap();
    symlink(root.join("data/x.csv"), root.join("in-file")).unwrap();
    symlink(root.join("data"), root.join("in-dir")).unwrap();
    symlink(root.join("nope"), root.join("dangling")).unwrap();
    std::fs::hard_link(root.join("real/pipeline.yaml"), root.join("copy.yaml")).unwrap();
    let before = tree(root);
    let api = spawn_file_writes(&wd);
    let secret = if_match("secret");
    for path in [
        ".env",
        ".ENV",
        "new/.env",
        ".git/config",
        "x.pem",
        "new/x.KEY",
        // The store does not exist yet.
        "var/cas/x",
        "VAR/Cas",
        "lineage.db",
        "lineage.db-wal",
        "out-file",
        "out-dir/secret.txt",
        "out-dir/new",
        "in-file",
        "in-dir/x.csv",
        "in-dir/new",
        "dangling",
        "dangling/new",
    ] {
        for (method, headers) in [("PUT", CREATE), ("PUT", &secret), ("DELETE", &secret)] {
            let got = change(&api, method, path, headers, b"x");
            expect(got, 404, "file_not_found", path);
        }
    }
    let pipeline = if_match(FILES_YAML);
    for path in ["real/pipeline.yaml", "REAL/Pipeline.YAML", "copy.yaml"] {
        for (method, headers) in [("PUT", CREATE), ("PUT", &pipeline), ("DELETE", &pipeline)] {
            let got = change(&api, method, path, headers, b"x");
            // On a case-sensitive file system the other spelling is not there: still refused.
            expect(got, 409, "use_pipeline_endpoint", path);
        }
    }
    assert_eq!(tree(root), before);
    assert_eq!(
        std::fs::read_to_string(root.join("mallops.yaml")).unwrap(),
        FILES_YAML
    );
    assert_eq!(
        std::fs::read_to_string(outside.path().join("secret.txt")).unwrap(),
        "secret"
    );
    assert_eq!(tree(outside.path()), ["secret.txt"]);
    api.stop();
}

/// A `PUT` of the content of `path` of which only the head is sent: the open connection.
fn open_put(api: &Api, path: &str, headers: &str) -> std::net::TcpStream {
    use std::io::Write as _;

    let mut s = std::net::TcpStream::connect(&api.addr).unwrap();
    s.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    let head = format!(
        "PUT /v1/files/content?path={path} HTTP/1.1\r\nHost: {}\r\n{headers}\
         Connection: close\r\n\r\n",
        api.addr
    );
    s.write_all(head.as_bytes()).unwrap();
    s
}

/// `open_put` with the token, of a creation of `len` declared bytes.
fn open_create(api: &Api, path: &str, len: usize) -> std::net::TcpStream {
    let headers = format!("Authorization: Bearer {TOKEN}\r\n{CREATE}Content-Length: {len}\r\n");
    open_put(api, path, &headers)
}

/// `(status, body)` of the answer on `s`.
fn answer(mut s: std::net::TcpStream) -> (u16, Value) {
    let mut res = String::new();
    s.read_to_string(&mut res).unwrap();
    let (head, body) = res.split_once("\r\n\r\n").unwrap();
    let st = head.split(' ').nth(1).unwrap().parse().unwrap();
    (st, serde_json::from_str(body).unwrap())
}

/// Binary data of 1.5 MiB.
fn blob() -> Vec<u8> {
    (0..3u32 << 19).map(|i| (i % 253) as u8 | 0x80).collect()
}

/// Waits until the server has `len` bytes in a temporary file: nothing is left unread, so its
/// answer is not lost to a reset.
fn wait_for_upload(dir: &std::path::Path, len: usize) {
    let started = common::wait_until(std::time::Duration::from_secs(2), || {
        tree(dir).iter().any(|p| {
            p.ends_with(".tmp")
                && std::fs::metadata(dir.join(p)).is_ok_and(|m| m.len() == len as u64)
        })
    });
    assert!(started, "{:?}", tree(dir));
}

#[test]
fn binary_and_large_files_are_created_with_their_bytes_and_hash() {
    use std::io::Write as _;

    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_file_writes(&wd);
    let data = blob();
    let hash = mallops_core::Digest::hash(&data).to_hex();

    let mut declared = open_create(&api, "a/b/declared.bin", data.len());
    declared.write_all(&data).unwrap();
    let headers =
        format!("Authorization: Bearer {TOKEN}\r\n{CREATE}Transfer-Encoding: chunked\r\n");
    let mut chunked = open_put(&api, "a/chunked.bin", &headers);
    for piece in data.chunks(100_000) {
        write!(chunked, "{:x}\r\n", piece.len()).unwrap();
        chunked.write_all(piece).unwrap();
        chunked.write_all(b"\r\n").unwrap();
    }
    chunked.write_all(b"0\r\n\r\n").unwrap();
    for (s, path) in [(declared, "a/b/declared.bin"), (chunked, "a/chunked.bin")] {
        let (st, v) = answer(s);
        assert_eq!((st, v["hash"].as_str()), (201, Some(hash.as_str())), "{v}");
        assert!(
            std::fs::read(wd.path().join(path)).unwrap() == data,
            "{path}"
        );
    }
    assert_eq!(
        tree(wd.path()),
        [
            "a",
            "a/b",
            "a/b/declared.bin",
            "a/chunked.bin",
            "mallops.yaml"
        ]
    );

    // Both are deleted whatever their content; `*` never overwrites.
    std::fs::write(wd.path().join("a/bin"), [0xff]).unwrap();
    let star = "If-Match: *\r\n";
    wd.write("a/text", "mine");
    expect(
        change(&api, "PUT", "a/text", star, b"x"),
        409,
        "file_changed",
        "text",
    );
    assert_eq!(std::fs::read(wd.path().join("a/text")).unwrap(), b"mine");
    expect(
        change(&api, "DELETE", "a/b", star, b""),
        409,
        "not_a_file",
        "folder",
    );
    for path in ["a/bin", "a/chunked.bin"] {
        expect(change(&api, "DELETE", path, star, b""), 204, "", path);
        assert!(!wd.path().join(path).exists(), "{path}");
    }
    for (path, st, code) in [
        ("nope", 404, "file_not_found"),
        (".env", 404, "file_not_found"),
        ("mallops.yaml", 409, "use_pipeline_endpoint"),
    ] {
        expect(change(&api, "DELETE", path, star, b""), st, code, path);
    }
    api.stop();
}

#[test]
fn an_upload_cut_or_stopped_half_way_leaves_nothing() {
    use std::io::Write as _;

    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_file_writes(&wd);
    let data = blob();

    let mut cut = open_create(&api, "new/dir/x", data.len());
    cut.write_all(&data[..data.len() / 2]).unwrap();
    wait_for_upload(wd.path(), data.len() / 2);
    drop(cut);
    let gone = common::wait_until(std::time::Duration::from_secs(2), || {
        tree(wd.path()) == ["mallops.yaml"]
    });
    assert!(gone, "{:?}", tree(wd.path()));

    let mut stopped = open_create(&api, "new/dir/x", data.len());
    stopped.write_all(&data[..data.len() / 2]).unwrap();
    wait_for_upload(wd.path(), data.len() / 2);
    let started = std::time::Instant::now();
    assert!(api.stop().0);
    // At once, not after the grace time.
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
    let (st, v) = answer(stopped);
    assert_eq!(
        (st, v["error"]["code"].as_str()),
        (503, Some("shutting_down"))
    );
    assert_eq!(tree(wd.path()), ["mallops.yaml"]);
}

#[test]
fn an_upload_blocks_no_other_write_and_overwrites_no_file_created_meanwhile() {
    use std::io::Write as _;

    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    let api = spawn_file_writes(&wd);
    let data = blob();
    let mut slow = open_create(&api, "x", data.len());
    slow.write_all(&data[..data.len() / 2]).unwrap();
    wait_for_upload(wd.path(), data.len() / 2);
    expect(change(&api, "PUT", "x", CREATE, b"first"), 201, "", "x");
    slow.write_all(&data[data.len() / 2..]).unwrap();
    let (st, v) = answer(slow);
    assert_eq!(
        (st, v["error"]["code"].as_str()),
        (409, Some("file_exists"))
    );
    assert_eq!(std::fs::read(wd.path().join("x")).unwrap(), b"first");
    assert_eq!(tree(wd.path()), ["mallops.yaml", "x"]);
    api.stop();
}

/// The answer comes although not one byte of the declared body was sent.
#[test]
fn what_can_be_refused_is_refused_before_the_body() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    wd.write("there", "x");
    let big = 1 << 30;
    let refused = |api: &Api, path: &str, token: &str, st: u16, code: &str| {
        let headers = format!("{token}{CREATE}Content-Length: {big}\r\n");
        let (got, v) = answer(open_put(api, path, &headers));
        assert_eq!(
            (got, v["error"]["code"].as_str()),
            (st, Some(code)),
            "{path}"
        );
    };
    let token = format!("Authorization: Bearer {TOKEN}\r\n");

    for (spawn, code) in [
        (
            spawn_read as fn(&WorkDir, &[(&str, &str)]) -> Api,
            "files_disabled",
        ),
        (|wd, _| spawn_files(wd), "write_disabled"),
    ] {
        let api = spawn(&wd, &[]);
        refused(&api, "y", &token, 403, code);
        refused(&api, "y", "", 401, "unauthorized");
        api.stop();
    }
    let api = spawn_file_writes(&wd);
    refused(&api, "y", "", 401, "unauthorized");
    for (path, st, code) in [
        ("there", 409, "file_exists"),
        (".env", 404, "file_not_found"),
        ("mallops.yaml", 409, "use_pipeline_endpoint"),
        ("..%2Fx", 400, "invalid_path"),
    ] {
        refused(&api, path, &token, st, code);
    }
    assert_eq!(tree(wd.path()), ["mallops.yaml", "there"]);
    api.stop();
}

#[test]
fn only_a_creation_is_over_the_body_limit() {
    use std::io::Write as _;

    let wd = WorkDir::new();
    wd.write("mallops.yaml", VALID);
    wd.write("x", "x");
    let api = spawn_file_writes(&wd);
    let big = (1 << 20) + 1;
    let token = format!("Authorization: Bearer {TOKEN}\r\n");

    let declared = format!("Host: {}\r\n{token}Content-Length: {big}\r\n", api.addr);
    for (method, path, headers) in [
        ("PUT", "/v1/pipeline", String::new()),
        ("POST", "/v1/pipeline/validate", String::new()),
        ("PUT", "/v1/files/content?path=x", if_match("x")),
        ("PUT", "/v1/files/content?path=y", String::new()),
        (
            "PUT",
            "/v1/files/content?path=y",
            format!("{CREATE}{}", if_match("x")),
        ),
        ("DELETE", "/v1/files/content?path=x", if_match("x")),
    ] {
        let res = api.req(method, path, &format!("{declared}{headers}"));
        assert_eq!(
            (status(&res), error_code(&res).as_str()),
            ("413", "payload_too_large"),
            "{method} {path}"
        );
    }

    // Not declared: counted as it arrives (the last chunk is not sent, so nothing is unread).
    let headers = format!("{token}{}Transfer-Encoding: chunked\r\n", if_match("x"));
    let mut s = open_put(&api, "x", &headers);
    write!(s, "{big:x}\r\n").unwrap();
    s.write_all(&vec![b'a'; big]).unwrap();
    let (st, v) = answer(s);
    assert_eq!(
        (st, v["error"]["code"].as_str()),
        (413, Some("payload_too_large"))
    );
    expect(
        change(&api, "PUT", "x", &if_match("x"), &[0xff]),
        415,
        "not_text",
        "binary",
    );
    assert_eq!(std::fs::read(wd.path().join("x")).unwrap(), b"x");
    api.stop();
}
