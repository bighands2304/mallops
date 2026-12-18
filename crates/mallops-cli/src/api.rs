//! `mallops api`: HTTP control API for one pipeline (ADR-0014 D1, D5; issue #195).
//!
//! Every request goes through, outermost first: `Host` check → CORS → bearer token → body size.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context as _;
use axum::extract::{DefaultBodyLimit, Request, State};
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
    /// Accepted `Host` names, lowercase, without port or brackets.
    hosts: [String; 4],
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
    if args.cors_origins.iter().any(|o| o == "*") {
        anyhow::bail!("--cors-origin `*` is not allowed: list the exact origins");
    }
    let (token, generated) = match &args.token_secret {
        Some(name) => {
            let secret = EnvSecretProvider.get(name)?;
            anyhow::ensure!(
                !secret.expose().is_empty(),
                "token secret `{name}` is empty"
            );
            (Digest::hash(secret.expose().as_bytes()), None)
        }
        None => {
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes)
                .map_err(|e| anyhow::anyhow!("cannot generate the token: {e}"))?;
            let t: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            (Digest::hash(t.as_bytes()), Some(t))
        }
    };
    let host = args
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    if !host
        .parse::<IpAddr>()
        .map_or(host == "localhost", |ip| ip.is_loopback())
    {
        eprintln!(
            "warning: the API listens on non-loopback host `{host}`: anyone who reaches it and has \
             the token controls the pipeline; there is no TLS"
        );
    }
    let state = Arc::new(Api {
        file: file.to_owned(),
        token,
        hosts: [
            host.clone(),
            "localhost".into(),
            "127.0.0.1".into(),
            "::1".into(),
        ],
        cors_origins: args.cors_origins.clone(),
    });
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        let shutdown = shutdown_signal().context("cannot install signal handlers")?;
        let listener = tokio::net::TcpListener::bind((host.as_str(), args.port))
            .await
            .with_context(|| format!("cannot bind {host}:{}", args.port))?;
        println!("listening on http://{}", listener.local_addr()?);
        if let Some(t) = generated {
            // The only place the token is ever written.
            println!("token: {t}");
        }
        axum::serve(listener, router(state))
            .with_graceful_shutdown(shutdown)
            .await
            .context("server failed")
    })
}

fn router(state: Arc<Api>) -> Router {
    Router::new()
        .route("/v1/health", get(health))
        .fallback(|| async {
            ApiError::new(StatusCode::NOT_FOUND, "not_found", "no such endpoint")
        })
        .method_not_allowed_fallback(|| async {
            let msg = "method not allowed on this endpoint";
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed", msg)
        })
        .layer(from_fn(body_limit))
        .layer(from_fn_with_state(Arc::clone(&state), auth))
        .layer(from_fn_with_state(Arc::clone(&state), cors))
        .layer(from_fn_with_state(state, check_host))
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
        .and_then(host_name)
        .is_some_and(|h| api.hosts.iter().any(|a| a.eq_ignore_ascii_case(h)));
    if !ok {
        let msg = "Host header not allowed: use the bound host, localhost or a loopback address";
        return ApiError::new(StatusCode::BAD_REQUEST, "host_not_allowed", msg).into_response();
    }
    next.run(req).await
}

/// The name in a `Host` value (`name[:port]`, `[v6][:port]`), `None` if malformed.
fn host_name(v: &str) -> Option<&str> {
    let (name, port) = match v.strip_prefix('[') {
        Some(v6) => {
            let (name, rest) = v6.split_once(']')?;
            let port = if rest.is_empty() {
                ""
            } else {
                rest.strip_prefix(':')?
            };
            (name, port)
        }
        None => v.split_once(':').unwrap_or((v, "")),
    };
    (!name.is_empty() && port.bytes().all(|b| b.is_ascii_digit())).then_some(name)
}

/// Exact-origin CORS: allowed origins get `Access-Control-Allow-Origin` and their preflight a
/// `204` without the token; other origins get no CORS header.
async fn cors(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    let Some(origin) = req
        .headers()
        .get(header::ORIGIN)
        .filter(|o| {
            api.cors_origins
                .iter()
                .any(|a| a.as_bytes() == o.as_bytes())
        })
        .cloned()
    else {
        return next.run(req).await;
    };
    let preflight = req.method() == Method::OPTIONS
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
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    h.append(header::VARY, HeaderValue::from_static("origin"));
    resp
}

/// `Authorization: Bearer <token>` on every request (scheme case-insensitive, RFC 7235).
async fn auth(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    // ponytail: comparing BLAKE3 digests keeps the timing independent of the token's bytes.
    let ok = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .is_some_and(|(scheme, t)| {
            scheme.eq_ignore_ascii_case("bearer") && Digest::hash(t.as_bytes()) == api.token
        });
    if !ok {
        let msg = "missing or invalid bearer token";
        return ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", msg).into_response();
    }
    next.run(req).await
}

/// `413` on a declared `Content-Length` over [`MAX_BODY`], also on routes that never read the
/// body ([`DefaultBodyLimit`] covers the extractors).
async fn body_limit(req: Request, next: Next) -> Response {
    let too_big = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_BODY as u64);
    if too_big {
        let msg = format!("request body larger than {MAX_BODY} bytes");
        return ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", msg)
            .into_response();
    }
    next.run(req).await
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
    fn host_name_strips_port_and_brackets() {
        assert_eq!(host_name("localhost"), Some("localhost"));
        assert_eq!(host_name("127.0.0.1:7700"), Some("127.0.0.1"));
        assert_eq!(host_name("[::1]"), Some("::1"));
        assert_eq!(host_name("[::1]:7700"), Some("::1"));
        assert_eq!(host_name("[::1]x"), None);
        assert_eq!(host_name("::1"), None);
        assert_eq!(host_name("a:b"), None);
        assert_eq!(host_name(""), None);
    }

    /// Status line of `POST /w` on a router whose only route is behind [`require_write`].
    fn post_write(allow: bool) -> String {
        use std::io::{Read as _, Write as _};

        let app = Router::new().route(
            "/w",
            axum::routing::post(|| async { "done" })
                .route_layer(from_fn_with_state(allow, require_write)),
        );
        let rt = tokio::runtime::Runtime::new().unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(async move { axum::serve(listener, app).await });
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        let req = "POST /w HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        s.write_all(req.as_bytes()).unwrap();
        let mut res = String::new();
        s.read_to_string(&mut res).unwrap();
        res
    }

    #[test]
    fn write_gate_needs_allow_write() {
        let res = post_write(false);
        assert!(res.starts_with("HTTP/1.1 403 "), "{res}");
        assert!(res.contains(r#""code":"write_disabled""#), "{res}");
        let res = post_write(true);
        assert!(res.starts_with("HTTP/1.1 200 "), "{res}");
        assert!(res.ends_with("done"), "{res}");
    }
}
