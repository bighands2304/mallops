//! Standard blocks of mallops (`std/…`), one Cargo feature per block (ADR-0001, ADR-0002).
//!
//! Blocks are registered explicitly with [`register_std`] (ADR-0007 D8): only the blocks whose
//! feature is enabled are compiled and registered.

#[cfg(any(feature = "deploy-local", feature = "deploy-docker"))]
pub mod deploy;
#[cfg(feature = "evaluate")]
mod evaluate;
#[cfg(feature = "explain")]
mod explain;
#[cfg(any(feature = "external", feature = "package"))]
mod external;
#[cfg(feature = "package")]
mod inference;
#[cfg(feature = "_ingest")]
// Without an ingest block only the shared Arrow/Parquet helpers are used (by preprocess / join / train.smartcore / evaluate / validate / predict.batch).
#[cfg_attr(
    not(any(feature = "ingest-csv", feature = "ingest-parquet")),
    allow(dead_code)
)]
mod ingest;
#[cfg(feature = "join")]
mod join;
#[cfg(feature = "lineage-sqlite")]
mod lineage;
#[cfg(any(feature = "evaluate", feature = "train-smartcore"))]
// Without `evaluate` (only `train.smartcore`'s `with.search`), clustering metrics and the JSON
// label helpers are unused.
#[cfg_attr(not(feature = "evaluate"), allow(dead_code))]
mod metrics;
#[cfg(feature = "lineage-mlflow")]
mod mlflow;
#[cfg(any(
    feature = "monitor-drift",
    feature = "monitor-profile",
    feature = "package",
    feature = "serve-http"
))]
mod monitor;
#[cfg(feature = "_mqtt")]
mod mqtt;
#[cfg(feature = "lineage-openlineage")]
mod openlineage;
#[cfg(feature = "package")]
mod package;
#[cfg(feature = "predict-batch")]
mod predict_batch;
#[cfg(feature = "predict-forecast")]
mod predict_forecast;
#[cfg(feature = "predictor")]
pub mod predictor;
#[cfg(feature = "preprocess-tabular")]
mod preprocess;
#[cfg(any(
    feature = "preprocess-tabular",
    feature = "explain",
    all(test, feature = "monitor-drift"),
    all(test, feature = "serve-http", feature = "monitor-profile")
))]
mod rng;
#[cfg(any(
    feature = "evaluate",
    feature = "predict-batch",
    all(feature = "serve-http", feature = "preprocess-tabular"),
    all(feature = "package", feature = "preprocess-tabular")
))]
mod rows;
#[cfg(any(
    feature = "predict-external",
    all(feature = "external", feature = "package")
))]
mod rows_worker;
#[cfg(feature = "serve-http")]
pub mod serve;
#[cfg(feature = "signing")]
pub mod signing;
#[cfg(any(feature = "train-smartcore", feature = "predict-smartcore"))]
mod smartcore_model;
#[cfg(feature = "storage-mqtt")]
mod storage_mqtt;
#[cfg(feature = "store-object")]
pub mod store;
#[cfg(all(test, any(feature = "_mqtt", feature = "serve-http")))]
mod test_log;
#[cfg(feature = "train-smartcore")]
mod train;
#[cfg(feature = "validate")]
mod validate;

#[cfg(feature = "package")]
pub use inference::InferencePackage;
#[cfg(feature = "lineage-sqlite")]
pub use lineage::{SqliteSink, read_events};
#[cfg(feature = "lineage-mlflow")]
pub use mlflow::{MlflowSink, read_metrics};
#[cfg(feature = "lineage-openlineage")]
pub use openlineage::OpenLineageSink;
#[cfg(feature = "package")]
pub use package::Package;
#[cfg(feature = "preprocess-tabular")]
pub use preprocess::transform::{FittedTransform, TRANSFORM_FILE};
#[cfg(feature = "store-object")]
pub use store::ObjectArtifactStore;

use mallops_core::{BlockRegistry, Error};

/// Flavor of a package made from the section `inference` of the pipeline file.
pub const GRAPH_FLAVOR: &str = "mallops-graph";

/// Refuses a package with [`GRAPH_FLAVOR`], for the readers of the packages of 0.2.
#[cfg(any(feature = "package", feature = "evaluate"))]
pub(crate) fn refuse_graph(artifact: &mallops_core::Artifact) -> Result<(), Error> {
    if artifact.manifest().flavor.as_deref() == Some(GRAPH_FLAVOR) {
        return Err(Error::Config(format!(
            "package {} holds the graph of the section `inference`, which this command cannot \
             run yet",
            artifact.id()
        )));
    }
    Ok(())
}

/// Payload file of an input profile artifact (`std/monitor.profile`).
#[cfg(any(
    feature = "package",
    feature = "monitor-profile",
    feature = "serve-http"
))]
pub(crate) const PROFILE_FILE: &str = "profile.json";

/// Flavor of an input profile artifact (`std/monitor.profile`).
#[cfg(any(
    feature = "package",
    feature = "monitor-profile",
    feature = "serve-http"
))]
pub(crate) const PROFILE_FLAVOR: &str = "mallops-profile";

/// gRPC health service that only the server running as process `pid` registers.
#[cfg(any(feature = "serve-grpc", all(unix, feature = "deploy-local")))]
pub(crate) fn pid_service(pid: u32) -> String {
    format!("mallops.pid.{pid}")
}

#[cfg(any(
    feature = "_store-cloud",
    feature = "_mqtt",
    feature = "lineage-openlineage",
    feature = "lineage-mlflow",
    feature = "serve-on-drift"
))]
pub(crate) fn install_tls() {
    // Fails only when a process-wide provider is already installed, which is then used as is.
    // ponytail: rustls deprecates the ring provider (no post-quantum key exchange); ring is the
    // chosen provider (no aws-lc / C toolchain), move to aws-lc-rs if PQ TLS becomes a requirement.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Validates an `http(s)` endpoint option (HTTP lineage sinks, drift webhook): no userinfo, query or
/// fragment, and `has_token` (a credential will be sent) needs `https` or a loopback host.
/// `url_key` / `token_key` name the options in the messages, which never repeat the URL.
#[cfg(feature = "_http-client")]
pub(crate) fn check_http_url(
    url: &str,
    url_key: &str,
    has_token: bool,
    token_key: &str,
) -> Result<reqwest::Url, Error> {
    let bad = |m: &str| Error::Config(format!("`{url_key}` {m}"));
    let url = reqwest::Url::parse(url).map_err(|_| bad("is not a valid URL"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(bad("must be an http(s) URL"));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(bad("must not contain userinfo, query or fragment"));
    }
    let Some(host) = url.host_str() else {
        return Err(bad("has no host"));
    };
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if has_token && url.scheme() == "http" && !loopback {
        return Err(Error::Config(format!(
            "`{token_key}` needs an https `{url_key}` (or http on a loopback host)"
        )));
    }
    Ok(url)
}

/// `Authorization: Bearer` header (marked sensitive) of an optional token; `key` names the option.
#[cfg(feature = "_http-client")]
pub(crate) fn bearer(
    token: Option<&mallops_core::Secret>,
    key: &str,
) -> Result<Option<reqwest::header::HeaderValue>, Error> {
    token
        .map(|k| {
            let mut v =
                reqwest::header::HeaderValue::from_str(&format!("Bearer {}", k.expose()))
                    .map_err(|_| Error::Config(format!("`{key}` is not a valid header value")))?;
            v.set_sensitive(true);
            Ok(v)
        })
        .transpose()
}

/// HTTP client of a lineage sink or the drift webhook: per-request `timeout`, never follows redirects.
#[cfg(feature = "_http-client")]
pub(crate) fn http_client(timeout: std::time::Duration) -> Result<reqwest::Client, Error> {
    install_tls();
    reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| Error::Config("cannot build the HTTP client".into()))
}

/// Queues `msg` without waiting; a full queue or a stopped worker drops it, counts it in `failed`
/// and logs only the first drop.
#[cfg(any(feature = "lineage-openlineage", feature = "lineage-mlflow"))]
pub(crate) fn try_enqueue<M>(
    sink: &str,
    tx: &tokio::sync::mpsc::Sender<M>,
    failed: &std::sync::atomic::AtomicU64,
    msg: M,
) {
    use std::sync::atomic::Ordering;
    if tx.try_send(msg).is_err() && failed.fetch_add(1, Ordering::Relaxed) == 0 {
        tracing::warn!(
            "{sink}: queue full or worker stopped, events dropped; further drops are only counted"
        );
    }
}

/// Queues `msg` and the flush marker, waiting at most `2 × timeout` for the worker to process
/// both; if it does not, reports the failures counted so far, since the worker will not.
#[cfg(any(feature = "lineage-openlineage", feature = "lineage-mlflow"))]
pub(crate) async fn enqueue_and_drain<M>(
    sink: &str,
    tx: &tokio::sync::mpsc::Sender<M>,
    failed: &std::sync::atomic::AtomicU64,
    timeout: std::time::Duration,
    msg: M,
    flush: impl FnOnce(tokio::sync::oneshot::Sender<()>) -> M,
) {
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let drained = tokio::time::timeout(timeout.saturating_mul(2), async {
        tx.send(msg).await.ok()?;
        tx.send(flush(done_tx)).await.ok()?;
        done_rx.await.ok()
    })
    .await;
    if !matches!(drained, Ok(Some(()))) {
        let n = failed.swap(0, std::sync::atomic::Ordering::Relaxed);
        if n > 0 {
            tracing::warn!("{sink}: {n} events failed to deliver");
        }
        tracing::warn!(
            "{sink}: {} events may be undelivered",
            tx.max_capacity() - tx.capacity()
        );
    }
}

/// Whether any string (key or value) in `value` contains `${secret:`; JSON never escapes `$`,
/// `{` or `:`.
#[cfg(any(
    feature = "_ingest", // ingest-*, preprocess-tabular, join, validate, monitor-*, evaluate, predict-*, train-smartcore
    feature = "_mqtt",
    feature = "external",
    feature = "package",
    feature = "deploy-local",
    feature = "deploy-docker"
))]
pub(crate) fn has_secret_ref(value: &impl serde::Serialize) -> bool {
    serde_json::to_string(value).is_ok_and(|json| json.contains("${secret:"))
}

/// Whether `name` is `[A-Za-z_][A-Za-z0-9_]*`, a variable name.
#[cfg(any(feature = "external", feature = "package"))]
pub(crate) fn is_env_name(name: &str) -> bool {
    !name.starts_with(|c: char| c.is_ascii_digit())
        && !name.is_empty()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Whether `name` is `[a-z][a-z0-9_]*`, a port name.
#[cfg(any(feature = "external", feature = "package"))]
pub(crate) fn is_port_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Non-empty `metadata.target` string of `manifest`, if present.
#[cfg(any(
    feature = "train-smartcore",
    feature = "evaluate",
    feature = "predict-batch",
    feature = "monitor-profile"
))]
pub(crate) fn meta_target(manifest: &mallops_core::Manifest) -> Option<&str> {
    manifest
        .metadata
        .get("target")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
}

/// Resolves the target column from `with.target` and `manifest.metadata["target"]`, failing if
/// both are set and disagree or if neither is set; `what` labels the artifact in errors
/// (e.g. `"input"` or `"test set"`).
#[cfg(any(feature = "train-smartcore", feature = "evaluate"))]
pub(crate) fn resolve_target(
    target: Option<&str>,
    manifest: &mallops_core::Manifest,
    what: &str,
) -> Result<String, Error> {
    match (target, meta_target(manifest)) {
        (Some(c), Some(m)) if c != m => Err(Error::Runtime(format!(
            "with.target `{c}` differs from the {what}'s metadata target `{m}`"
        ))),
        (Some(t), _) | (None, Some(t)) => Ok(t.to_owned()),
        (None, None) => Err(Error::Runtime(format!(
            "target column not specified in `with.target` or {what} manifest metadata"
        ))),
    }
}

/// JSON Schema of a block's `with:`, derived from its serde config type `T` (#240).
///
/// Draft 2020-12 with every subschema inlined: the schema is nested in `blocks list --json` and
/// `GET /v1/blocks`, where root-relative `$ref`s would not resolve. The root `title` and
/// `description` (the private type's name and doc comment) are dropped.
#[cfg(feature = "schema")]
// ponytail: unused only in a `schema` build without any block; no per-block cfg list to keep in sync.
#[allow(dead_code)]
pub(crate) fn schema_of<T: schemars::JsonSchema>() -> serde_json::Value {
    let mut schema = schemars::generate::SchemaSettings::draft2020_12()
        .with(|s| s.inline_subschemas = true)
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value();
    if let Some(root) = schema.as_object_mut() {
        root.remove("title");
        root.remove("description");
    }
    schema
}

/// Registers every feature-enabled standard block into `registry`.
///
/// The deploy blocks (`std/deploy.*`) are not registered here: they need to know how to start
/// the server, so the host calls [`deploy::register_deploy`] (a deviation from ADR-0007 D8).
///
/// # Errors
///
/// [`Error::Validation`] if a standard block id is already registered.
#[allow(unused_variables)] // with `--no-default-features` no block is registered
pub fn register_std(registry: &mut BlockRegistry) -> Result<(), Error> {
    #[allow(unused_imports)] // only the blocks that share state need it
    use std::sync::Arc;

    #[cfg(feature = "ingest-csv")]
    registry.register(Arc::new(ingest::csv::IngestCsv::new()))?;
    #[cfg(feature = "ingest-mqtt")]
    registry.register(Arc::new(ingest::mqtt::IngestMqtt::new()))?;
    #[cfg(feature = "ingest-parquet")]
    registry.register(Arc::new(ingest::parquet::IngestParquet::new()))?;
    #[cfg(feature = "preprocess-tabular")]
    registry.register(Arc::new(preprocess::PreprocessTabular::new()))?;
    #[cfg(feature = "join")]
    registry.register(Arc::new(join::Join::new()))?;
    #[cfg(feature = "external")]
    registry.register(Arc::new(external::External::new()))?;
    #[cfg(feature = "train-smartcore")]
    registry.register(Arc::new(train::smartcore::TrainSmartcore::new()))?;
    // One predictor registry shared by the evaluate and predict.batch blocks. Without a
    // `predict-*` feature the blocks register but fail at run time with "no predictor for flavor".
    #[cfg(any(feature = "evaluate", feature = "predict-batch"))]
    let predictors = {
        let mut predictors = predictor::PredictorRegistry::new();
        predictor::register_std_predictors(&mut predictors)?;
        Arc::new(predictors)
    };
    #[cfg(feature = "evaluate")]
    {
        registry.register(Arc::new(evaluate::Evaluate::classification(Arc::clone(
            &predictors,
        ))))?;
        registry.register(Arc::new(evaluate::Evaluate::regression(Arc::clone(
            &predictors,
        ))))?;
        registry.register(Arc::new(evaluate::Evaluate::clustering(Arc::clone(
            &predictors,
        ))))?;
    }
    #[cfg(feature = "explain")]
    {
        registry.register(Arc::new(explain::ExplainPermutation::new(Arc::clone(
            &predictors,
        ))))?;
        registry.register(Arc::new(explain::ExplainPackage::new(Arc::clone(
            &predictors,
        ))))?;
    }
    #[cfg(feature = "predict-batch")]
    registry.register(Arc::new(predict_batch::PredictBatch::new(Arc::clone(
        &predictors,
    ))))?;
    #[cfg(feature = "predict-forecast")]
    registry.register(Arc::new(predict_forecast::PredictForecast::new(
        Arc::clone(&predictors),
    )))?;
    #[cfg(feature = "package")]
    {
        registry.register(Arc::new(package::PackageBlock::new()))?;
        registry.register(Arc::new(inference::Inference::new()))?;
        registry.register(Arc::new(inference::ServeBlock::source_http()))?;
        registry.register(Arc::new(inference::ServeBlock::source_grpc()))?;
        registry.register(Arc::new(inference::ServeBlock::sink_reply()))?;
    }
    #[cfg(feature = "validate")]
    registry.register(Arc::new(validate::ValidateTabular::new()))?;
    #[cfg(feature = "monitor-drift")]
    registry.register(Arc::new(monitor::drift::MonitorDrift::new()))?;
    #[cfg(feature = "monitor-profile")]
    registry.register(Arc::new(monitor::profile::MonitorProfile::new()))?;
    #[cfg(feature = "storage-mqtt")]
    registry.register(Arc::new(storage_mqtt::StorageMqtt::new()))?;
    Ok(())
}

#[cfg(doctest)]
#[doc = include_str!("../../../docs/guides/write-rust-block.md")]
pub mod write_rust_block_guide {}

#[cfg(test)]
mod tests {
    use mallops_core::{BlockRef, BlockRegistry, Error};

    use super::register_std;

    #[cfg(not(feature = "schema"))]
    #[test]
    fn no_config_schema_without_the_schema_feature() {
        let mut registry = BlockRegistry::new();
        register_std(&mut registry).unwrap();
        for spec in registry.list() {
            assert!(spec.config_schema.is_none(), "{}", spec.id);
        }
    }

    #[cfg(all(feature = "schema", feature = "_ingest"))]
    #[test]
    fn schema_of_inlines_subschemas_and_drops_the_root_title() {
        let s = super::schema_of::<Vec<crate::ingest::Column>>();
        assert!(
            s.get("title").is_none() && s.get("description").is_none(),
            "{s}"
        );
        assert!(!s.to_string().contains("$ref"), "{s}");
        let column = &s["items"];
        assert_eq!(column["required"], serde_json::json!(["name", "type"]));
        assert_eq!(column["additionalProperties"], false);
        assert_eq!(
            column["properties"]["type"]["enum"],
            serde_json::json!(["bool", "int64", "float64", "string", "date32", "timestamp"])
        );
    }

    #[cfg(any(feature = "lineage-openlineage", feature = "lineage-mlflow"))]
    #[tokio::test]
    async fn try_enqueue_counts_drops_on_a_full_queue() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let failed = AtomicU64::default();
        for _ in 0..4 {
            super::try_enqueue("t", &tx, &failed, 0u8);
        }
        assert_eq!(failed.load(Ordering::Relaxed), 3); // one queued, three dropped
    }

    #[cfg(any(feature = "lineage-openlineage", feature = "lineage-mlflow"))]
    #[tokio::test]
    async fn enqueue_and_drain_reports_and_resets_the_count_when_the_worker_is_gone() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Duration;

        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let failed = AtomicU64::new(3);
        let flush = |_: tokio::sync::oneshot::Sender<()>| 0u8;
        super::enqueue_and_drain("t", &tx, &failed, Duration::from_secs(1), 0u8, flush).await;
        assert_eq!(failed.load(Ordering::Relaxed), 0);
    }

    #[cfg(any(feature = "train-smartcore", feature = "evaluate"))]
    #[test]
    fn resolve_target_matches_overrides_and_errors() {
        use mallops_core::{ArtifactKind, Manifest};

        let bare = Manifest::new(ArtifactKind::Features, "parquet");
        let with_y = bare
            .clone()
            .with_metadata_entry("target", serde_json::json!("y"));
        let with_empty = bare
            .clone()
            .with_metadata_entry("target", serde_json::json!(""));

        assert_eq!(
            super::resolve_target(Some("y"), &bare, "input").unwrap(),
            "y"
        );
        assert_eq!(super::resolve_target(None, &with_y, "input").unwrap(), "y");
        assert_eq!(
            super::resolve_target(Some("y"), &with_y, "input").unwrap(),
            "y"
        );

        let diff = super::resolve_target(Some("x"), &with_y, "test set").unwrap_err();
        assert_eq!(
            diff.to_string(),
            "runtime error: with.target `x` differs from the test set's metadata target `y`"
        );
        let missing = super::resolve_target(None, &with_empty, "input").unwrap_err();
        assert_eq!(
            missing.to_string(),
            "runtime error: target column not specified in `with.target` or input manifest metadata"
        );
    }

    #[test]
    fn register_std_only_enabled() {
        let mut registry = BlockRegistry::new();
        register_std(&mut registry).unwrap();

        let csv: BlockRef = "std/ingest.csv".parse().unwrap();
        let mqtt: BlockRef = "std/ingest.mqtt".parse().unwrap();
        let parquet: BlockRef = "std/ingest.parquet".parse().unwrap();
        let preprocess: BlockRef = "std/preprocess.tabular".parse().unwrap();
        let join: BlockRef = "std/join".parse().unwrap();
        let external: BlockRef = "std/external".parse().unwrap();
        let train_smartcore: BlockRef = "std/train.smartcore".parse().unwrap();
        let eval_cls: BlockRef = "std/evaluate.classification".parse().unwrap();
        let eval_reg: BlockRef = "std/evaluate.regression".parse().unwrap();
        let eval_cluster: BlockRef = "std/evaluate.clustering".parse().unwrap();
        let package: BlockRef = "std/package".parse().unwrap();
        let validate: BlockRef = "std/validate.tabular".parse().unwrap();
        let explain: BlockRef = "std/explain.permutation".parse().unwrap();
        let explain_package: BlockRef = "std/explain.package".parse().unwrap();
        let drift: BlockRef = "std/monitor.drift".parse().unwrap();
        let profile: BlockRef = "std/monitor.profile".parse().unwrap();
        let predict_batch: BlockRef = "std/predict.batch".parse().unwrap();
        let predict_forecast: BlockRef = "std/predict.forecast".parse().unwrap();
        let storage_mqtt: BlockRef = "std/storage.mqtt".parse().unwrap();

        assert_eq!(registry.contains(&csv), cfg!(feature = "ingest-csv"));
        assert_eq!(registry.contains(&mqtt), cfg!(feature = "ingest-mqtt"));
        assert_eq!(
            registry.contains(&parquet),
            cfg!(feature = "ingest-parquet")
        );
        assert_eq!(
            registry.contains(&preprocess),
            cfg!(feature = "preprocess-tabular")
        );
        assert_eq!(registry.contains(&join), cfg!(feature = "join"));
        assert_eq!(registry.contains(&external), cfg!(feature = "external"));
        assert_eq!(
            registry.contains(&train_smartcore),
            cfg!(feature = "train-smartcore")
        );
        assert_eq!(registry.contains(&eval_cls), cfg!(feature = "evaluate"));
        assert_eq!(registry.contains(&eval_reg), cfg!(feature = "evaluate"));
        assert_eq!(registry.contains(&eval_cluster), cfg!(feature = "evaluate"));
        assert_eq!(registry.contains(&explain), cfg!(feature = "explain"));
        assert_eq!(
            registry.contains(&explain_package),
            cfg!(feature = "explain")
        );
        assert_eq!(registry.contains(&package), cfg!(feature = "package"));
        for id in [
            "std/inference",
            "std/source.http",
            "std/source.grpc",
            "std/sink.reply",
        ] {
            let id: BlockRef = id.parse().unwrap();
            assert_eq!(registry.contains(&id), cfg!(feature = "package"), "{id}");
        }
        assert_eq!(registry.contains(&validate), cfg!(feature = "validate"));
        assert_eq!(registry.contains(&drift), cfg!(feature = "monitor-drift"));
        assert_eq!(
            registry.contains(&profile),
            cfg!(feature = "monitor-profile")
        );
        assert_eq!(
            registry.contains(&predict_batch),
            cfg!(feature = "predict-batch")
        );
        assert_eq!(
            registry.contains(&predict_forecast),
            cfg!(feature = "predict-forecast")
        );
        assert_eq!(
            registry.contains(&storage_mqtt),
            cfg!(feature = "storage-mqtt")
        );
    }

    #[test]
    fn register_std_twice_fails() {
        let mut registry = BlockRegistry::new();
        register_std(&mut registry).unwrap();
        let second = register_std(&mut registry);
        if cfg!(any(
            feature = "ingest-csv",
            feature = "ingest-mqtt",
            feature = "ingest-parquet",
            feature = "preprocess-tabular",
            feature = "external",
            feature = "train-smartcore",
            feature = "evaluate",
            feature = "explain",
            feature = "package",
            feature = "predict-batch",
            feature = "validate",
            feature = "monitor-drift",
            feature = "monitor-profile",
            feature = "join",
            feature = "storage-mqtt"
        )) {
            assert!(matches!(second, Err(Error::Validation(_))), "{second:?}");
        } else {
            assert!(second.is_ok(), "{second:?}");
        }
    }
}
