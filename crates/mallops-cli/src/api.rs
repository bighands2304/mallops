//! `mallops api`: HTTP control API for one pipeline (ADR-0014 D1, D5; issue #195).
//!
//! Every request goes through, outermost first: `Host` check → CORS → bearer token → body size.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context as _;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::uri::Authority;
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use mallops_core::{Digest, EnvSecretProvider, SecretProvider as _};
use serde_json::json;

use crate::shutdown_signal;

/// Largest accepted request body (ADR-0014 D5).
const MAX_BODY: usize = 1 << 20;

/// Flags of `mallops api`.
#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// Bind host; a non-loopback host logs a warning (no TLS: use a reverse proxy).
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Bind port, 0 = OS-assigned.
    #[arg(long, default_value_t = 7700)]
    port: u16,
    /// Read the bearer token from `MALLOPS_SECRET_<NAME>` (default: a random token, printed once
    /// at startup).
    #[arg(long, value_name = "NAME")]
    token_secret: Option<String>,
    /// Enable the endpoints that change state (write the pipeline, start runs…).
    #[arg(long)]
    allow_write: bool,
    /// Allow cross-origin requests from ORIGIN (exact match, e.g. `http://localhost:5173`; never
    /// `*`). Repeatable.
    #[arg(long = "cors-origin", value_name = "ORIGIN")]
    cors_origins: Vec<String>,
}

/// State shared by the middleware.
struct Api {
    /// The pipeline file this process serves.
    #[expect(dead_code, reason = "read by the pipeline and run endpoints (#192)")]
    file: PathBuf,
    /// BLAKE3 of the bearer token.
    token: Digest,
    /// `--host` without brackets: accepted as a `Host` name.
    host: String,
    /// The address the listener is bound to.
    local: IpAddr,
    cors_origins: Vec<String>,
}

/// The one error type of the API: `{"error": {"code", "message", "details"}}` (ADR-0014 D3).
pub(crate) struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    pub(crate) fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // ponytail: `details` is always empty until validation errors fill it (#192).
        let body =
            json!({ "error": { "code": self.code, "message": self.message, "details": [] } });
        let mut r = (self.status, Json(body)).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            r.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        r
    }
}

/// Runs the API until Ctrl-C / SIGTERM.
pub(crate) fn api(file: &Path, args: &Args) -> anyhow::Result<()> {
    for o in &args.cors_origins {
        anyhow::ensure!(
            !(o.is_empty() || o == "null" || o.contains('*') || o.ends_with('/'))
                && !o.contains(char::is_whitespace),
            "--cors-origin `{o}` is not allowed: give an exact origin like `http://localhost:5173` \
             (no `*`, `null`, spaces or trailing `/`)"
        );
    }
    let (token, generated) = match &args.token_secret {
        Some(name) => {
            let secret = EnvSecretProvider.get(name)?;
            anyhow::ensure!(
                !secret.expose().trim().is_empty(),
                "token secret `{name}` is empty"
            );
            (Digest::hash(secret.expose().as_bytes()), None)
        }
        None => {
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes)
                .map_err(|e| anyhow::anyhow!("cannot generate the token: {e}"))?;
            let t = format!("{:032x}", u128::from_ne_bytes(bytes));
            (Digest::hash(t.as_bytes()), Some(t))
        }
    };
    let host = args.host.trim_start_matches('[').trim_end_matches(']');
    let ip = host.parse::<IpAddr>().ok();
    if !ip.map_or(host.eq_ignore_ascii_case("localhost"), |ip| {
        ip.is_loopback()
    }) {
        let only = if ip.is_some_and(|ip| ip.is_unspecified()) {
            "; only IP addresses or `localhost` are accepted in the Host header"
        } else {
            ""
        };
        eprintln!(
            "warning: the API listens on non-loopback host `{host}`: anyone who reaches it and has \
             the token controls the pipeline; there is no TLS{only}"
        );
    }
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        let shutdown = shutdown_signal().context("cannot install signal handlers")?;
        let listener = tokio::net::TcpListener::bind((host, args.port))
            .await
            .with_context(|| format!("cannot bind {host}:{}", args.port))?;
        let local = listener.local_addr()?;
        println!("listening on http://{local}");
        if let Some(t) = generated {
            // The only place the token is ever written.
            println!("token: {t}");
        }
        let state = Arc::new(Api {
            file: file.to_owned(),
            token,
            host: host.to_owned(),
            local: local.ip(),
            cors_origins: args.cors_origins.clone(),
        });
        axum::serve(listener, router(state))
            .with_graceful_shutdown(shutdown)
            .await
            .context("server failed")
    })
}

fn router(state: Arc<Api>) -> Router {
    let routes = Router::new()
        .route("/v1/health", get(health))
        .fallback(|| async {
            ApiError::new(StatusCode::NOT_FOUND, "not_found", "no such endpoint")
        })
        .method_not_allowed_fallback(|| async {
            let msg = "method not allowed on this endpoint";
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed", msg)
        });
    limit_body(routes)
        .layer(from_fn_with_state(Arc::clone(&state), auth))
        .layer(from_fn_with_state(Arc::clone(&state), cors))
        .layer(from_fn_with_state(state, check_host))
}

/// The 1 MiB body limit: [`body_limit`] for a declared `Content-Length`, [`DefaultBodyLimit`]
/// for the extractors that read the body.
fn limit_body(routes: Router) -> Router {
    routes
        .layer(from_fn(body_limit))
        .layer(DefaultBodyLimit::max(MAX_BODY))
}

async fn health() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") }))
}

/// `Host` allowlist against DNS rebinding: `400 host_not_allowed` otherwise.
async fn check_host(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    let ok = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|h| host_allowed(h, &api.host, api.local));
    if !ok {
        let msg = "Host header not allowed: use the bound host, localhost or a loopback address";
        return ApiError::new(StatusCode::BAD_REQUEST, "host_not_allowed", msg).into_response();
    }
    next.run(req).await
}

/// Whether `Host: value` may reach an API bound to `--host bind` at address `local`: a loopback
/// IP, the bound IP (any IP when bound to `0.0.0.0` / `::`: an IP literal cannot be rebound),
/// `localhost` or `bind`. Never `0.0.0.0` / `::`.
fn host_allowed(value: &str, bind: &str, local: IpAddr) -> bool {
    let Ok(a) = value.parse::<Authority>() else {
        return false;
    };
    let name = a.host();
    if a.as_str().contains('@') || (a.as_str().len() > name.len() && a.port_u16().is_none()) {
        return false;
    }
    match name
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
    {
        Ok(ip) => {
            let (ip, local) = (ip.to_canonical(), local.to_canonical());
            !ip.is_unspecified() && (ip.is_loopback() || ip == local || local.is_unspecified())
        }
        Err(_) => name.eq_ignore_ascii_case("localhost") || name.eq_ignore_ascii_case(bind),
    }
}

/// Exact-origin CORS: allowed origins get `Access-Control-Allow-Origin` and their preflight a
/// `204` without the token; other origins get no CORS header. Off without `--cors-origin`.
async fn cors(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    if api.cors_origins.is_empty() {
        return next.run(req).await;
    }
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .filter(|o| {
            api.cors_origins
                .iter()
                .any(|a| a.as_bytes() == o.as_bytes())
        })
        .cloned();
    let preflight = origin.is_some()
        && req.method() == Method::OPTIONS
        && req
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);
    let mut resp = if preflight {
        let mut r = StatusCode::NO_CONTENT.into_response();
        let h = r.headers_mut();
        let methods = HeaderValue::from_static("GET, POST, PUT");
        h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, methods);
        let headers = HeaderValue::from_static("authorization, content-type, if-match");
        h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, headers);
        r
    } else {
        next.run(req).await
    };
    let h = resp.headers_mut();
    if let Some(origin) = origin {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    }
    h.append(header::VARY, HeaderValue::from_static("origin"));
    resp
}

/// `Authorization: Bearer <token>` on every request (scheme case-insensitive, RFC 7235).
async fn auth(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    let ok = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .is_some_and(|(scheme, t)| {
            // Constant time over the digests (`Digest`'s `==` stops at the first difference).
            let (got, want) = (Digest::hash(t.as_bytes()), api.token);
            let diff = got.as_bytes().iter().zip(want.as_bytes());
            scheme.eq_ignore_ascii_case("bearer") && diff.fold(0, |acc, (a, b)| acc | (a ^ b)) == 0
        });
    if !ok {
        let msg = "missing or invalid bearer token";
        return ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", msg).into_response();
    }
    next.run(req).await
}

/// `413` on a declared `Content-Length` over [`MAX_BODY`], also on routes that never read the
/// body; the plain-text `413` of [`DefaultBodyLimit`] becomes an [`ApiError`].
async fn body_limit(req: Request, next: Next) -> Response {
    let too_big = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_BODY as u64);
    let resp = if too_big {
        None
    } else {
        Some(next.run(req).await)
    };
    match resp {
        Some(r) if r.status() != StatusCode::PAYLOAD_TOO_LARGE => r,
        _ => {
            let msg = format!("request body larger than {MAX_BODY} bytes");
            ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", msg).into_response()
        }
    }
}

/// `route_layer` for write endpoints: `403 write_disabled` unless `--allow-write`.
#[cfg_attr(not(test), expect(dead_code, reason = "first write endpoint: #192"))]
async fn require_write(State(allow): State<bool>, req: Request, next: Next) -> Response {
    if !allow {
        let msg = "write endpoints are disabled: start `mallops api` with `--allow-write`";
        return ApiError::new(StatusCode::FORBIDDEN, "write_disabled", msg).into_response();
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_allowed_by_address() {
        let lo: IpAddr = "127.0.0.1".parse().unwrap();
        let any: IpAddr = "0.0.0.0".parse().unwrap();
        for ok in [
            "localhost:1",
            "127.0.0.2",
            "[0:0:0:0:0:0:0:1]:7",
            "[::ffff:127.0.0.1]",
        ] {
            assert!(host_allowed(ok, "127.0.0.1", lo), "{ok}");
        }
        for no in [
            "evil.test",
            "0.0.0.0",
            "[::]",
            "10.0.0.1",
            "u@localhost",
            "localhost:x",
            "",
        ] {
            assert!(!host_allowed(no, "127.0.0.1", lo), "{no}");
        }
        assert!(host_allowed("10.0.0.1:7700", "0.0.0.0", any));
        assert!(!host_allowed("0.0.0.0", "0.0.0.0", any));
        assert!(!host_allowed("box.lan", "0.0.0.0", any));
        assert!(host_allowed(
            "BOX.lan",
            "box.lan",
            "10.0.0.1".parse().unwrap()
        ));
    }

    /// Raw response to `req` from `app` on a real socket; the request is written from another
    /// thread so a server that answers before reading it all cannot block the test.
    fn call(app: Router, req: Vec<u8>) -> String {
        use std::io::{Read as _, Write as _};

        let rt = tokio::runtime::Runtime::new().unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(async move { axum::serve(listener, app).await });
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        let mut w = s.try_clone().unwrap();
        std::thread::spawn(move || {
            let _ = w.write_all(&req);
        });
        // A reset after the response (unread request bytes) is not an error here.
        let (mut res, mut buf) = (Vec::new(), [0; 4096]);
        while let Ok(n @ 1..) = s.read(&mut buf) {
            res.extend_from_slice(&buf[..n]);
        }
        String::from_utf8_lossy(&res).into_owned()
    }

    #[test]
    fn write_gate_needs_allow_write() {
        let post = |allow| {
            let app = Router::new().route(
                "/w",
                axum::routing::post(|| async { "done" })
                    .route_layer(from_fn_with_state(allow, require_write)),
            );
            let req =
                "POST /w HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            call(app, req.into())
        };
        let res = post(false);
        assert!(res.starts_with("HTTP/1.1 403 "), "{res}");
        assert!(res.contains(r#""code":"write_disabled""#), "{res}");
        let res = post(true);
        assert!(res.starts_with("HTTP/1.1 200 "), "{res}");
        assert!(res.ends_with("done"), "{res}");
    }

    #[test]
    fn chunked_body_over_the_limit_is_413() {
        let app = limit_body(Router::new().route(
            "/b",
            axum::routing::post(|b: axum::body::Bytes| async move { b.len().to_string() }),
        ));
        let mut req = format!(
            "POST /b HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
             {:x}\r\n",
            MAX_BODY + 1
        )
        .into_bytes();
        req.extend(std::iter::repeat_n(b'a', MAX_BODY + 1));
        req.extend(b"\r\n0\r\n\r\n");
        let res = call(app, req);
        assert!(res.starts_with("HTTP/1.1 413 "), "{res}");
        assert!(res.contains(r#""code":"payload_too_large""#), "{res}");
    }
}
