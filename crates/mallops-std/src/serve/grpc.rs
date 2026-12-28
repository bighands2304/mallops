//! gRPC front end of [`Server`](super::Server): the same [`answer`] and [`Guard`] as `/predict`.

use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use axum::http::StatusCode;
use mallops_core::Error;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request, Response, Status};
use tonic_health::ServingStatus;
use tonic_health::server::HealthReporter;

use super::{Fail, Guard, ServeHandle, answer, internal};

// Generated from `proto/mallops/v1/predictor.proto` (see `tests::pb_up_to_date`); never edit.
#[rustfmt::skip]
#[allow(clippy::all, dead_code, missing_docs)]
pub(super) mod pb {
    include!("pb/mallops.v1.rs");
}

use pb::predictor_server::{Predictor, PredictorServer, SERVICE_NAME};
use pb::{PredictRequest, PredictResponse};

const PATH: &str = "/mallops.v1.Predictor/Predict";

struct Svc {
    handle: ServeHandle,
    guard: Arc<Guard>,
}

#[tonic::async_trait]
impl Predictor for Svc {
    async fn predict(
        &self,
        req: Request<PredictRequest>,
    ) -> Result<Response<PredictResponse>, Status> {
        let start = Instant::now();
        let _in_flight = self.guard.metrics.in_flight();
        let req_bytes = req.get_ref().json.len();
        let res = match tokio::time::timeout(self.guard.timeout, self.admit(req)).await {
            Ok(r) => r,
            Err(_) => Err((StatusCode::GATEWAY_TIMEOUT, "request timed out".into())),
        };
        let res = res.map_err(status);
        let code = res.as_ref().map_or_else(Status::code, |_| Code::Ok);
        self.guard.metrics.request(
            "Predict",
            format!("{code:?}"),
            start.elapsed().as_secs_f64(),
        );
        tracing::info!(
            method = "POST",
            path = PATH,
            code = ?code,
            latency_ms = start.elapsed().as_millis() as u64,
            req_bytes,
            resp_bytes = res.as_ref().map_or(0, Vec::len),
            "request"
        );
        Ok(Response::new(PredictResponse { json: res? }))
    }
}

impl Svc {
    /// Auth, concurrency permit and the shared `/predict` logic.
    async fn admit(&self, req: Request<PredictRequest>) -> Result<Vec<u8>, Fail> {
        let bearer = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        let permit = Arc::new(self.guard.check(bearer)?);
        let value = answer(&self.handle, req.into_inner().json.into(), permit).await?;
        serde_json::to_vec(&value).map_err(|e| internal(Error::Runtime(e.to_string())))
    }
}

/// The gRPC code of a `/predict` failure.
fn status((code, msg): Fail) -> Status {
    let code = match code {
        StatusCode::BAD_REQUEST => Code::InvalidArgument,
        StatusCode::UNAUTHORIZED => Code::Unauthenticated,
        StatusCode::SERVICE_UNAVAILABLE => Code::Unavailable,
        StatusCode::GATEWAY_TIMEOUT => Code::DeadlineExceeded,
        _ => Code::Internal,
    };
    Status::new(code, msg)
}

/// The health services: `""`, `mallops.v1.Predictor` and `mallops.pid.<own pid>`.
fn services() -> [String; 3] {
    [
        String::new(),
        SERVICE_NAME.into(),
        crate::pid_service(std::process::id()),
    ]
}

/// Sets all [`services`] to SERVING (`up`) or NOT_SERVING.
async fn set_health(r: &HealthReporter, up: bool) {
    let s = if up {
        ServingStatus::Serving
    } else {
        ServingStatus::NotServing
    };
    for name in services() {
        r.set_service_status(name, s).await;
    }
}

/// Serves `Predict` and the health service on `listener` until `shutdown` resolves.
pub(super) async fn run(
    handle: ServeHandle,
    guard: Arc<Guard>,
    max_body_bytes: usize,
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Error> {
    let (reporter, health) = tonic_health::server::health_reporter();
    // The reporter starts `""` as SERVING: all names follow the load state before serving.
    let mut loaded = handle.0.loaded.subscribe();
    let up = *loaded.borrow();
    set_health(&reporter, up).await;
    // Open `Health/Watch` streams would keep the server alive: removing the services ends them.
    // The late load is followed inside this future, so it cannot register them again.
    let mut reporter = reporter;
    let shutdown = async move {
        tokio::pin!(shutdown);
        tokio::select! {
            // `wait_for` also sees a load that already happened; `Err` = server gone. The inner
            // block keeps its `Ref` out of the handler, which awaits.
            ok = async { loaded.wait_for(|l| *l).await.is_ok() } => {
                if ok {
                    set_health(&reporter, true).await;
                }
                shutdown.await;
            }
            () = &mut shutdown => {}
        }
        for name in services() {
            reporter.clear_service_status(&name).await;
        }
    };
    let predictor =
        PredictorServer::new(Svc { handle, guard }).max_decoding_message_size(max_body_bytes);
    TonicServer::builder()
        .add_service(health)
        .add_service(predictor)
        .serve_with_incoming_shutdown(TcpIncoming::from(listener), shutdown)
        .await
        .map_err(|e| Error::Runtime(format!("serve: {e}")))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    /// The committed `pb/` matches the `.proto`; `MALLOPS_REGEN_PB=1` rewrites it.
    #[test]
    fn pb_up_to_date() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let fds =
            protox::compile(["mallops/v1/predictor.proto"], [dir.join("../../proto")]).unwrap();
        let out = tempfile::tempdir().unwrap();
        tonic_prost_build::configure()
            .build_transport(false)
            .out_dir(out.path())
            .compile_fds(fds)
            .unwrap();
        let generated = std::fs::read_to_string(out.path().join("mallops.v1.rs")).unwrap();
        let committed_path = dir.join("src/serve/pb/mallops.v1.rs");
        if std::env::var_os("MALLOPS_REGEN_PB").is_some() {
            std::fs::write(&committed_path, &generated).unwrap();
        }
        // CRLF: a Windows checkout may convert line endings.
        let committed = std::fs::read_to_string(&committed_path)
            .unwrap()
            .replace("\r\n", "\n");
        assert!(
            committed == generated,
            "src/serve/pb is stale: run `MALLOPS_REGEN_PB=1 cargo test -p mallops-std --features serve-grpc pb_up_to_date`"
        );
    }
}
