//! `run` (with `runs/latest.json`) and `store verify` (task 10.2).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use crate::cron::Cron;
use anyhow::Context as _;
use mallops_core::config::{LineageConfig, PipelineConfig};
use mallops_core::{
    ArtifactId, ArtifactStore, CancelSource, CancelToken, Digest, JsonSink, LineageSink,
    LocalStore, MemoryStore, RelPath, RunId, RunSummary, Runtime, RuntimeConfig, Status,
    ValidatedPipeline,
};
use mallops_core::{EnvSecretProvider, SecretProvider};
pub(crate) use mallops_edge::{LATEST_PATH, base_dir, latest_package, parse_latest};
use mallops_std::{MlflowSink, OpenLineageSink, SqliteSink};

/// Schema version of `runs/latest.json`.
const LATEST_DOC_VERSION: u32 = 1;

pub(crate) enum StoreKind {
    Local,
    Memory,
    /// Remote object store addressed by a URL in `store.path` (`s3://`, `gs://`, `az://`).
    #[cfg(feature = "store-remote")]
    Object,
}

/// Store kinds this build accepts in `store.kind`, with what each is.
const STORE_KINDS: &[(&str, &str)] = &[
    ("local", "A directory on this machine, at `store.path`."),
    (
        "memory",
        "In memory, lost when the process ends: for tests.",
    ),
    #[cfg(feature = "store-remote")]
    (
        "object",
        "An object store at the URL in `store.path` (`s3://`, `gs://`, `az://`).",
    ),
];

/// Lineage sinks `lineage[].sink` accepts, with what each is.
const LINEAGE_SINKS: [(&str, &str); 4] = [
    (
        "json",
        "`runs/<run-id>/lineage.json` in the store; what `mallops runs` reads.",
    ),
    ("sqlite", "A SQLite database; what `mallops runs` reads."),
    (
        "openlineage",
        "OpenLineage `RunEvent`s POSTed to an HTTP endpoint.",
    ),
    (
        "mlflow",
        "Runs, params and metrics logged to an MLflow tracking server.",
    ),
];

/// The name of `list` equal to `name`: parsers match on it, so only listed names are accepted.
fn listed(list: &[(&'static str, &str)], name: &str) -> Option<&'static str> {
    list.iter().map(|(n, _)| *n).find(|n| *n == name)
}

/// The names of `list`, as an error message writes them.
fn supported(list: &[(&str, &str)]) -> String {
    let names: Vec<&str> = list.iter().map(|(n, _)| *n).collect();
    format!("`{}`", names.join("`, `"))
}

/// Keys of `with` of each lineage sink.
const SQLITE_KEYS: [&str; 1] = ["path"];
const OPENLINEAGE_KEYS: [&str; 4] = ["url", "namespace", "api_key_secret", "timeout_secs"];
const MLFLOW_KEYS: [&str; 4] = ["tracking_uri", "experiment", "token_secret", "timeout_secs"];

pub(crate) fn parse_store_kind(kind: &str) -> anyhow::Result<StoreKind> {
    match listed(STORE_KINDS, kind) {
        Some("local") => Ok(StoreKind::Local),
        Some("memory") => Ok(StoreKind::Memory),
        #[cfg(feature = "store-remote")]
        Some("object") => Ok(StoreKind::Object),
        #[cfg(not(feature = "store-remote"))]
        None if kind == "object" => anyhow::bail!(
            "store kind `object` needs a `mallops` built with the `store-remote` feature"
        ),
        _ => anyhow::bail!(
            "unsupported store kind `{kind}` (supported: {})",
            supported(STORE_KINDS)
        ),
    }
}

/// A validated lineage sink of `mallops.yaml`.
enum SinkKind {
    Json,
    /// SQLite database, relative to the pipeline directory.
    Sqlite(PathBuf),
    /// OpenLineage HTTP endpoint; the secret is resolved only when the sink is built.
    OpenLineage {
        url: String,
        namespace: String,
        api_key_secret: Option<String>,
        timeout_secs: u64,
    },
    /// MLflow tracking server; the token secret is resolved only when the sink is built.
    Mlflow {
        tracking_uri: String,
        experiment: String,
        token_secret: Option<String>,
        timeout_secs: u64,
    },
}

/// `with` of sink `sink` as a map (null is empty); keys outside `allowed` are errors.
fn with_map(sink: &str, with: &serde_json::Value, allowed: &[&str]) -> anyhow::Result<WithMap> {
    let map = match with {
        serde_json::Value::Null => serde_json::Map::new(),
        serde_json::Value::Object(map) => map.clone(),
        _ => anyhow::bail!("lineage sink `{sink}`: `with` must be a mapping"),
    };
    if let Some(key) = map.keys().find(|k| !allowed.contains(&k.as_str())) {
        if allowed.is_empty() {
            anyhow::bail!("lineage sink `{sink}` takes no options (unknown key `with.{key}`)");
        }
        let supported = allowed.join("`, `");
        anyhow::bail!("lineage sink `{sink}`: unknown key `with.{key}` (supported: `{supported}`)");
    }
    Ok(map)
}

type WithMap = serde_json::Map<String, serde_json::Value>;

/// String option `with.<key>` of sink `sink`, if set.
fn opt_str(sink: &str, map: &WithMap, key: &str) -> anyhow::Result<Option<String>> {
    match map.get(key) {
        None => Ok(None),
        Some(serde_json::Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => anyhow::bail!("lineage sink `{sink}`: `{key}` must be a string"),
    }
}

/// Required string option `with.<key>` of sink `sink`.
fn req_str(sink: &str, map: &WithMap, key: &str) -> anyhow::Result<String> {
    opt_str(sink, map, key)?.with_context(|| format!("lineage sink `{sink}`: needs `with.{key}`"))
}

/// Secret name `with.<key>` of sink `sink`, if set; never read here, never empty.
fn secret_name(sink: &str, map: &WithMap, key: &str) -> anyhow::Result<Option<String>> {
    let name = opt_str(sink, map, key)?;
    if name.as_deref().is_some_and(|k| k.trim().is_empty()) {
        anyhow::bail!("lineage sink `{sink}`: `{key}` must not be empty");
    }
    Ok(name)
}

/// `with.timeout_secs` of sink `sink`, default 5.
fn timeout_secs(sink: &str, map: &WithMap) -> anyhow::Result<u64> {
    match map.get("timeout_secs") {
        None => Ok(5),
        Some(v) => v.as_u64().with_context(|| {
            format!("lineage sink `{sink}`: `timeout_secs` must be a positive integer")
        }),
    }
}

/// `sink: openlineage` options; unknown keys and invalid values are errors, the secret is not read.
fn parse_openlineage(with: &serde_json::Value) -> anyhow::Result<SinkKind> {
    const SINK: &str = "openlineage";
    let map = with_map(SINK, with, &OPENLINEAGE_KEYS)?;
    let url = req_str(SINK, &map, "url")?;
    let namespace = opt_str(SINK, &map, "namespace")?.unwrap_or_else(|| "mallops".into());
    let api_key_secret = secret_name(SINK, &map, "api_key_secret")?;
    let timeout_secs = timeout_secs(SINK, &map)?;
    OpenLineageSink::check_config(&url, &namespace, timeout_secs, api_key_secret.is_some())
        .map_err(|e| anyhow::anyhow!("lineage sink `{SINK}`: {e}"))?;
    Ok(SinkKind::OpenLineage {
        url,
        namespace,
        api_key_secret,
        timeout_secs,
    })
}

/// `sink: mlflow` options; unknown keys and invalid values are errors, the secret is not read.
fn parse_mlflow(cfg: &PipelineConfig, with: &serde_json::Value) -> anyhow::Result<SinkKind> {
    const SINK: &str = "mlflow";
    let map = with_map(SINK, with, &MLFLOW_KEYS)?;
    let tracking_uri = req_str(SINK, &map, "tracking_uri")?;
    let experiment = opt_str(SINK, &map, "experiment")?.unwrap_or_else(|| cfg.name.clone());
    let token_secret = secret_name(SINK, &map, "token_secret")?;
    let timeout_secs = timeout_secs(SINK, &map)?;
    MlflowSink::check_config(
        &tracking_uri,
        &experiment,
        timeout_secs,
        token_secret.is_some(),
    )
    .map_err(|e| anyhow::anyhow!("lineage sink `{SINK}`: {e}"))?;
    Ok(SinkKind::Mlflow {
        tracking_uri,
        experiment,
        token_secret,
        timeout_secs,
    })
}

/// Database path of `sink: sqlite`; `with` is null, `{}` or `{ path: <string> }` and nothing else.
pub(crate) fn parse_sqlite_path(
    cfg: &PipelineConfig,
    with: &serde_json::Value,
) -> anyhow::Result<PathBuf> {
    let path = opt_str("sqlite", &with_map("sqlite", with, &SQLITE_KEYS)?, "path")?;
    match path {
        Some(path) if path.contains("${secret:") => {
            anyhow::bail!("lineage sink `sqlite`: `path` cannot reference a secret")
        }
        Some(path) if path.trim().is_empty() => {
            anyhow::bail!("lineage sink `sqlite`: `path` must not be empty")
        }
        Some(path) => Ok(PathBuf::from(path)),
        None if matches!(parse_store_kind(&cfg.store.kind)?, StoreKind::Local) => {
            Ok(Path::new(&cfg.store.path).join("lineage.db"))
        }
        None => {
            anyhow::bail!("lineage sink `sqlite` needs `with.path` when the store is not `local`")
        }
    }
}

/// Where `mallops <command>` reads lineage events from: `Some(path)` is the `sqlite` sink (relative
/// to the pipeline directory), `None` the `json` sink in the store. Only these two sinks are
/// looked at (remote sinks are neither validated nor built); `sqlite` wins over `json`.
pub(crate) fn events_source(
    cfg: &PipelineConfig,
    command: &str,
) -> anyhow::Result<Option<PathBuf>> {
    let sinks = match &cfg.lineage {
        LineageConfig::Sinks(sinks) => sinks.as_slice(),
        _ => &[],
    };
    if let Some(sink) = sinks.iter().find(|s| s.sink == "sqlite") {
        return parse_sqlite_path(cfg, &sink.with).map(Some);
    }
    if sinks.iter().any(|s| s.sink == "json") {
        return Ok(None);
    }
    anyhow::bail!("mallops {command} needs a `json` or `sqlite` lineage sink")
}

fn parse_lineage_sinks(cfg: &PipelineConfig) -> anyhow::Result<Vec<SinkKind>> {
    match &cfg.lineage {
        LineageConfig::Off => Ok(Vec::new()),
        LineageConfig::Sinks(sinks) => sinks
            .iter()
            .map(|sink| match listed(&LINEAGE_SINKS, &sink.sink) {
                Some("json") => with_map("json", &sink.with, &[]).map(|_| SinkKind::Json),
                Some("sqlite") => parse_sqlite_path(cfg, &sink.with).map(SinkKind::Sqlite),
                Some("openlineage") => parse_openlineage(&sink.with),
                Some("mlflow") => parse_mlflow(cfg, &sink.with),
                _ => anyhow::bail!(
                    "unsupported lineage sink `{}` (supported: {})",
                    sink.sink,
                    supported(&LINEAGE_SINKS)
                ),
            })
            .collect(),
        _ => anyhow::bail!("unsupported lineage configuration"),
    }
}

/// JSON Schema of `mallops.yaml` as this CLI reads it: the core schema, with the store kinds and
/// the lineage sinks (and the `with` of each) that the core cannot list (ADR-0006).
pub(crate) fn pipeline_schema() -> serde_json::Value {
    use serde_json::json;
    let mut schema = mallops_core::config::pipeline_config_json_schema();
    let defs = &mut schema["$defs"];
    let kind = &mut defs["StoreConfig"]["properties"]["kind"];
    kind["description"] = json!("Store kind.");
    kind["oneOf"] = STORE_KINDS
        .iter()
        .map(|(kind, what)| json!({ "const": kind, "description": what }))
        .collect();
    let timeout = json!({
        "type": "integer",
        "minimum": 1,
        "default": 5,
        "description": "Seconds to wait for each request (default `5`).",
    });
    let options = |properties: serde_json::Value, required: &[&str]| {
        let mut with = json!({
            "type": "object",
            "properties": properties,
            "additionalProperties": false,
            "description": "Options of the sink.",
        });
        if !required.is_empty() {
            with["required"] = json!(required);
        }
        with
    };
    let with_schema = |name: &str| match name {
        "sqlite" => {
            let mut with = options(
                json!({ "path": {
                    "type": "string",
                    "description": "Database file, relative to the pipeline directory (default `<store.path>/lineage.db`, needed when the store is not `local`).",
                } }),
                &[],
            );
            with["type"] = json!(["object", "null"]);
            with
        }
        "openlineage" => options(
            json!({
                "url": { "type": "string", "description": "Endpoint receiving the events (`http://` or `https://`)." },
                "namespace": { "type": "string", "default": "mallops", "description": "OpenLineage namespace (default `mallops`)." },
                "api_key_secret": { "type": "string", "description": "Name of the secret sent as `Authorization: Bearer`." },
                "timeout_secs": timeout,
            }),
            &["url"],
        ),
        "mlflow" => options(
            json!({
                "tracking_uri": { "type": "string", "description": "Tracking server (`http://` or `https://`)." },
                "experiment": { "type": "string", "description": "Experiment name (default the pipeline name)." },
                "token_secret": { "type": "string", "description": "Name of the secret sent as `Authorization: Bearer`." },
                "timeout_secs": timeout,
            }),
            &["tracking_uri"],
        ),
        // `json`
        _ => json!({
            "type": ["object", "null"],
            "additionalProperties": false,
            "description": "No options.",
        }),
    };
    let variants: Vec<serde_json::Value> = LINEAGE_SINKS
        .iter()
        .map(|(name, what)| {
            let with = with_schema(name);
            // a sink whose options have required keys cannot omit `with`
            let required: &[&str] = if with.get("required").is_some() {
                &["sink", "with"]
            } else {
                &["sink"]
            };
            json!({
                "type": "object",
                "description": what,
                "properties": {
                    "sink": { "const": name, "description": "Sink name." },
                    "with": with,
                },
                "required": required,
                "additionalProperties": false,
            })
        })
        .collect();
    defs["LineageSinkConfig"] = json!({
        "description": "One lineage sink (`- sink: json`).",
        "oneOf": variants,
    });
    schema
}

/// Verifies that the CLI supports the store kind, lineage sinks and schedules configured in `cfg`;
/// returns the parsed `triggers.schedule`.
pub(crate) fn check_backends(cfg: &PipelineConfig) -> anyhow::Result<Vec<Cron>> {
    parse_store_kind(&cfg.store.kind)?;
    parse_lineage_sinks(cfg)?;
    let schedule = cfg.triggers.iter().flat_map(|t| &t.schedule);
    schedule
        .enumerate()
        .map(|(i, expr)| {
            Cron::parse(expr).map_err(|e| anyhow::anyhow!("triggers.schedule[{i}]: `{expr}`: {e}"))
        })
        .collect()
}

/// Fails with `<what> needs a persistent store` for `memory` stores (also `object` on `memory://`).
pub(crate) fn require_persistent(cfg: &PipelineConfig, what: &str) -> anyhow::Result<()> {
    if cfg.store.kind == "memory"
        || (cfg.store.kind == "object" && cfg.store.path.starts_with("memory://"))
    {
        anyhow::bail!("{what} needs a persistent store");
    }
    Ok(())
}

pub(crate) fn open_store(
    base: &Path,
    cfg: &PipelineConfig,
) -> anyhow::Result<Arc<dyn ArtifactStore>> {
    match parse_store_kind(&cfg.store.kind)? {
        StoreKind::Local => Ok(Arc::new(LocalStore::new(base.join(&cfg.store.path))?)),
        StoreKind::Memory => Ok(Arc::new(MemoryStore::new())),
        #[cfg(feature = "store-remote")]
        StoreKind::Object => Ok(Arc::new(mallops_std::store::ObjectArtifactStore::from_url(
            &cfg.store.path,
        )?)),
    }
}

/// Like [`open_store`], but a local store must already exist (it is never created).
pub(crate) fn open_existing_store(
    base: &Path,
    cfg: &PipelineConfig,
) -> anyhow::Result<Arc<dyn ArtifactStore>> {
    if matches!(parse_store_kind(&cfg.store.kind)?, StoreKind::Local) {
        let path = base.join(&cfg.store.path);
        if !path.exists() {
            anyhow::bail!("store not found: {}", path.display());
        }
    }
    open_store(base, cfg)
}

/// Node id to `with:` as written in the YAML (`${env:…}` and `${secret:…}` literal), the node
/// params sent to MLflow. The `${env:…}` values used in `with:` travel separately, as run params.
fn raw_params(raw: &PipelineConfig) -> Vec<(String, serde_json::Value)> {
    raw.blocks
        .iter()
        .map(|(id, b)| (id.clone(), b.with.clone()))
        .collect()
}

fn build_lineage(
    cfg: &PipelineConfig,
    raw: &PipelineConfig,
    env: &BTreeMap<String, String>,
    store: &Arc<dyn ArtifactStore>,
) -> anyhow::Result<Vec<Arc<dyn LineageSink>>> {
    parse_lineage_sinks(cfg)?
        .into_iter()
        .map(|kind| match kind {
            SinkKind::Json => {
                Ok(Arc::new(JsonSink::new(Arc::clone(store))) as Arc<dyn LineageSink>)
            }
            SinkKind::Sqlite(path) => SqliteSink::open(&path)
                .map(|sink| Arc::new(sink) as Arc<dyn LineageSink>)
                .map_err(|e| anyhow::anyhow!("lineage sink sqlite: {}: {e}", path.display())),
            SinkKind::OpenLineage {
                url,
                namespace,
                api_key_secret,
                timeout_secs,
            } => api_key_secret
                .map(|name| EnvSecretProvider.get(&name))
                .transpose()
                .and_then(|key| {
                    OpenLineageSink::new(&url, &namespace, &cfg.name, key.as_ref(), timeout_secs)
                })
                .map(|sink| Arc::new(sink) as Arc<dyn LineageSink>)
                .map_err(|e| anyhow::anyhow!("lineage sink openlineage: {e}")),
            SinkKind::Mlflow {
                tracking_uri,
                experiment,
                token_secret,
                timeout_secs,
            } => {
                let params = raw_params(raw);
                token_secret
                    .map(|name| EnvSecretProvider.get(&name))
                    .transpose()
                    .and_then(|token| {
                        MlflowSink::new(
                            &tracking_uri,
                            &experiment,
                            &cfg.name,
                            params,
                            Arc::clone(store),
                            token.as_ref(),
                            timeout_secs,
                        )
                    })
                    .map(|sink| {
                        let sink = sink.with_run_params(
                            env.iter().map(|(k, v)| (format!("env.{k}"), v.clone())),
                        );
                        Arc::new(sink) as Arc<dyn LineageSink>
                    })
                    .map_err(|e| anyhow::anyhow!("lineage sink mlflow: {e}"))
            }
        })
        .collect()
}

/// Best-effort `git rev-parse HEAD` in `base`; only called by `run`.
fn git_commit(base: &Path) -> Option<String> {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(base)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8(out.stdout).ok()?;
    let trimmed = stdout.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn print_summary(pipeline: &ValidatedPipeline, summary: &RunSummary) {
    let mut executed = 0usize;
    let mut cached = 0usize;
    let mut failed = 0usize;
    let mut skipped = 0usize;
    let mut cancelled = 0usize;

    for node in pipeline.nodes() {
        let Some(ns) = summary.nodes.get(&node.id) else {
            continue;
        };
        match ns.status {
            Status::Succeeded if ns.cached => cached += 1,
            Status::Succeeded => executed += 1,
            Status::Failed => failed += 1,
            Status::Skipped => skipped += 1,
            Status::Cancelled => cancelled += 1,
            _ => {}
        }
        let status = ns.status.as_str();
        let cached_tag = if ns.cached { " (cached)" } else { "" };
        let ms = ns.duration.as_millis();
        let err_str = ns.error.as_ref().map(ToString::to_string);
        let detail: Vec<&str> = ns
            .reason
            .as_deref()
            .into_iter()
            .chain(err_str.as_deref())
            .collect();
        let suffix = if detail.is_empty() {
            String::new()
        } else {
            format!(": {}", detail.join(": "))
        };
        println!("{} {status}{cached_tag} {ms}ms{suffix}", node.id);
    }

    println!(
        "run {}: {executed} executed, {cached} cached, {failed} failed, {skipped} skipped, {cancelled} cancelled",
        summary.run_id
    );
}

fn latest_json(pipeline_name: &str, summary: &RunSummary) -> anyhow::Result<Vec<u8>> {
    let outputs: BTreeMap<&str, BTreeMap<&str, String>> = summary
        .nodes
        .iter()
        .map(|(node, ns)| {
            let ports = ns
                .outputs
                .iter()
                .map(|(port, id)| (port.as_str(), id.to_hex()))
                .collect();
            (node.as_str(), ports)
        })
        .collect();
    let doc = serde_json::json!({
        "v": LATEST_DOC_VERSION,
        "pipeline": pipeline_name,
        "run": summary.run_id.to_string(),
        "outputs": outputs,
    });
    serde_json::to_vec(&doc).context("cannot serialize runs/latest.json")
}

/// The config as written in `src`: every `${env:NAME}` stays literal.
fn raw_config(src: &str, origin: &str) -> anyhow::Result<PipelineConfig> {
    Ok(PipelineConfig::from_yaml_str(src, origin, &|n| {
        Some(format!("${{env:{n}}}"))
    })?)
}

/// Collects every `${env:NAME}` named in the string values of `v` (never in object keys).
pub(crate) fn env_refs(v: &serde_json::Value, out: &mut BTreeSet<String>) {
    match v {
        serde_json::Value::String(s) => {
            let mut rest = s.as_str();
            while let Some(i) = rest.find("${env:") {
                rest = &rest[i + 6..];
                if let Some(end) = rest.find('}') {
                    out.insert(rest[..end].to_string());
                    rest = &rest[end..];
                }
            }
        }
        serde_json::Value::Array(a) => a.iter().for_each(|x| env_refs(x, out)),
        serde_json::Value::Object(o) => o.values().for_each(|x| env_refs(x, out)),
        _ => {}
    }
}

/// The `${env:…}` values the run read and the `with:` of a block uses, by name; with the sections
/// only the blocks of `build` (the others are read by `serve`). `${env:…}` values are non-secret by
/// contract; names with the secret prefix are dropped with a warning.
fn used_env(raw: &PipelineConfig, read: BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut names = BTreeSet::new();
    let sections = raw.has_sections();
    raw.blocks
        .iter()
        .filter(|(id, _)| !sections || raw.build.as_ref().is_some_and(|s| s.contains_key(*id)))
        .for_each(|(_, b)| env_refs(&b.with, &mut names));
    read.into_iter()
        .filter(|(k, _)| {
            if !names.contains(k) {
                return false;
            }
            let secret = k.to_ascii_uppercase().starts_with("MALLOPS_SECRET_");
            if secret {
                eprintln!(
                    "warning: ${{env:{k}}} is not recorded in the configuration of the run, but \
                     its value is in the package if the block is also in `inference`: use \
                     ${{secret:…}} (`secrets` of `std/external`) instead"
                );
            }
            !secret
        })
        .collect()
}

/// Writes `runs/<id>/config.json`: the blocks and the sections `build` and
/// `inference` as written in the YAML (`${env:…}` and `${secret:…}` stay literal) plus the
/// `${env:…}` values of [`used_env`].
async fn write_config(
    store: &dyn ArtifactStore,
    raw: &PipelineConfig,
    env: &BTreeMap<String, String>,
    summary: &RunSummary,
) -> anyhow::Result<()> {
    let doc = serde_json::json!({
        "v": 1,
        "pipeline": raw.name,
        "blocks": raw.blocks,
        "build": raw.build,
        "inference": raw.inference,
        "env": env,
    });
    let key = RelPath::parse(&format!("runs/{}/config.json", summary.run_id))?;
    store.put_meta(&key, &serde_json::to_vec(&doc)?).await?;
    Ok(())
}

/// One node of the run, as the metrics see it.
struct NodeMetric<'a> {
    id: &'a str,
    status: Status,
    cached: bool,
    seconds: f64,
}

/// Escapes a label value for the Prometheus text format.
fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// A gauge: its `# HELP` and `# TYPE` lines, then one `(labels, value)` sample per item.
fn gauge(o: &mut String, name: &str, help: &str, samples: Vec<(String, String)>) {
    use std::fmt::Write as _;
    let _ = writeln!(o, "# HELP {name} {help}\n# TYPE {name} gauge");
    for (labels, value) in samples {
        let _ = writeln!(o, "{name}{{{labels}}} {value}");
    }
}

/// Prometheus text exposition of a finished run (node-exporter textfile collector). Labels come
/// from closed sets: validated node ids, `Status::as_str` and the escaped pipeline name.
fn metrics_text(
    pipeline: &str,
    seconds: f64,
    success: bool,
    timestamp: u64,
    nodes: &[NodeMetric<'_>],
) -> String {
    let p = format!("pipeline=\"{}\"", escape_label(pipeline));
    let one = |v: String| vec![(p.clone(), v)];
    let per_node = |f: &dyn Fn(&NodeMetric<'_>) -> String| {
        nodes
            .iter()
            .map(|n| (format!("{p},node=\"{}\"", n.id), f(n)))
            .collect()
    };
    let state = |n: &NodeMetric<'_>| {
        if n.cached && n.status == Status::Succeeded {
            "cached"
        } else {
            n.status.as_str()
        }
    };
    let by_status = ["succeeded", "failed", "skipped", "cancelled", "cached"]
        .map(|s| {
            let count = nodes.iter().filter(|n| state(n) == s).count();
            (format!("{p},status=\"{s}\""), count.to_string())
        })
        .to_vec();
    let mut o = String::new();
    let o = &mut o;
    gauge(
        o,
        "mallops_run_duration_seconds",
        "Wall-clock duration of the run.",
        one(seconds.to_string()),
    );
    gauge(
        o,
        "mallops_run_success",
        "1 if no node failed or was cancelled, else 0.",
        one(u8::from(success).to_string()),
    );
    gauge(
        o,
        "mallops_run_last_timestamp_seconds",
        "Unix time at which the run ended.",
        one(timestamp.to_string()),
    );
    gauge(
        o,
        "mallops_run_nodes",
        "Nodes of the run by status (cached ones apart).",
        by_status,
    );
    gauge(
        o,
        "mallops_run_node_duration_seconds",
        "Duration of a node.",
        per_node(&|n| n.seconds.to_string()),
    );
    gauge(
        o,
        "mallops_run_node_cached",
        "1 if the node was served from the cache, else 0.",
        per_node(&|n| u8::from(n.cached).to_string()),
    );
    std::mem::take(o)
}

/// Writes `text` to `path` atomically: a temporary file in the same directory, then a rename.
fn write_atomic(path: &Path, text: &str) -> std::io::Result<()> {
    if path.file_name().is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "no file name in path",
        ));
    }
    let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
    let res = std::fs::write(&tmp, text).and_then(|()| std::fs::rename(&tmp, path));
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// Writes the metrics file of a finished run; a failure is a warning, never a run failure.
fn write_metrics(
    path: &Path,
    pipeline: &ValidatedPipeline,
    summary: &RunSummary,
    elapsed: std::time::Duration,
) {
    let nodes: Vec<NodeMetric<'_>> = pipeline
        .nodes()
        .iter()
        .filter_map(|n| {
            let ns = summary.nodes.get(&n.id)?;
            Some(NodeMetric {
                id: &n.id,
                status: ns.status,
                cached: ns.cached,
                seconds: ns.duration.as_secs_f64(),
            })
        })
        .collect();
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let text = metrics_text(
        &pipeline.config().name,
        elapsed.as_secs_f64(),
        summary.is_success(),
        timestamp,
        &nodes,
    );
    if let Err(e) = write_atomic(path, &text) {
        eprintln!("warning: cannot write metrics file {}: {e}", path.display());
    }
}

/// Name of the `kind` lock file of pipeline `name`, hashed because the name may hold any
/// character.
pub(crate) fn lock_file_name(kind: &str, name: &str) -> String {
    format!(
        "{kind}-{}.lock",
        &Digest::hash(name.as_bytes()).to_hex()[..16]
    )
}

/// One attempt at the exclusive lock of `path`, released when the returned file is dropped (or the
/// process ends). `None` if someone else holds it, `Some(None)` if the file system cannot lock.
pub(crate) fn try_lock_file(path: &Path) -> anyhow::Result<Option<Option<File>>> {
    let context = || format!("cannot lock {}", path.display());
    // Write access, not append: on Windows `LockFileEx` refuses an append-only handle.
    let file = File::options()
        .write(true)
        .truncate(false)
        .create(true)
        .open(path)
        .with_context(context)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(Some(file))),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) if e.kind() == ErrorKind::Unsupported => {
            eprintln!("warning: {}: {e}; running without a lock", path.display());
            Ok(Some(None))
        }
        Err(TryLockError::Error(e)) => Err(e).with_context(context),
    }
}

/// [`try_lock_file`] for a run: a held lock is an error (`busy` says who may hold it), or with
/// `wait` is waited for until `cancel`.
pub(crate) async fn lock_pipeline(
    path: &Path,
    busy: &str,
    wait: bool,
    cancel: &CancelToken,
) -> anyhow::Result<Option<File>> {
    loop {
        if let Some(lock) = try_lock_file(path)? {
            return Ok(lock);
        }
        anyhow::ensure!(wait, "{busy} (lock {})", path.display());
        tokio::select! {
            () = cancel.cancelled() => anyhow::bail!("run cancelled while waiting for the lock"),
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

/// Executes the batch DAG of `file`, prints a summary and records `runs/latest.json` when every
/// node succeeds. `run_id` replaces the generated id; with `cancel_on_stdin_close` EOF on stdin
/// cancels the run like Ctrl-C. With `wait_lock` a locked pipeline is waited for, not refused.
pub(crate) fn run(
    file: &Path,
    jobs: Option<usize>,
    no_cache: bool,
    metrics_file: Option<&Path>,
    run_id: Option<RunId>,
    cancel_on_stdin_close: bool,
    wait_lock: bool,
) -> anyhow::Result<()> {
    // Absolute now: the process enters the pipeline directory below.
    let metrics_file = metrics_file.map(std::path::absolute).transpose()?;
    // The file is read once: the validated config feeds the run, a second parse that leaves
    // `${env:…}` unresolved feeds `config.json` and the MLflow params; only the `${env:…}` values
    // used in `with:` (non-secret by contract) are recorded, never `${secret:…}`.
    let origin = file.display().to_string();
    let src = std::fs::read_to_string(file)
        .map_err(|e| mallops_core::Error::Config(format!("{origin}: {e}")))?;
    let read = RefCell::new(BTreeMap::new());
    let config = PipelineConfig::from_yaml_str(&src, &origin, &|n| {
        let v = std::env::var(n).ok();
        if let Some(v) = &v {
            read.borrow_mut().insert(n.to_string(), v.clone());
        }
        v
    })?;
    let pipeline = config.validate(&crate::registry_with(Some((file, &config)))?)?;
    let cfg = pipeline.config();
    check_backends(cfg)?;
    if cfg.register.is_some() {
        require_persistent(cfg, "register:")?;
    }

    // Relative paths in block configs (e.g. `std/ingest.csv` `path`) resolve like `store.path`:
    // against the directory of `mallops.yaml`.
    let dir = base_dir(file);
    std::env::set_current_dir(dir)
        .with_context(|| format!("cannot enter pipeline directory {}", dir.display()))?;
    let base = Path::new(".");
    let store = open_store(base, cfg)?;
    let raw = raw_config(&src, &origin)?;
    let env = used_env(&raw, read.into_inner());
    let lineage = build_lineage(cfg, &raw, &env, &store)?;

    let mut rt_cfg = RuntimeConfig::new(Arc::clone(&store));
    if let Some(max_jobs) = jobs {
        rt_cfg.max_jobs = max_jobs;
    }
    rt_cfg.no_cache = no_cache;
    rt_cfg.run_id = run_id;
    rt_cfg.lineage = lineage;
    rt_cfg.git_commit = git_commit(base);

    // Ctrl-C, SIGTERM or SIGHUP cancel the run cooperatively, so blocks can stop their children
    // (e.g. the process group of `std/external`, which no longer receives the terminal's SIGINT).
    // Without the handlers those signals would kill `mallops` and orphan that group.
    let cancel = CancelSource::new();
    rt_cfg.cancel = cancel.token();

    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    let (shutdown, mut hangup) = {
        let _rt = rt.enter();
        (
            crate::shutdown_signal().context("cannot install signal handlers")?,
            crate::Hangup::install().context("cannot install the SIGHUP handler")?,
        )
    };
    let (eof, stdin_closed) = tokio::sync::oneshot::channel();
    if cancel_on_stdin_close {
        // A plain thread, not `spawn_blocking`: dropping the runtime would wait for this read, and
        // the parent keeps stdin open until this process exits.
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
            let _ = eof.send(());
        });
    }
    rt.spawn(async move {
        tokio::select! {
            () = shutdown => {}
            Some(()) = hangup.recv() => {}
            // Without the flag the sender is just dropped: `Err` disables this branch.
            Ok(()) = stdin_closed => {}
        }
        cancel.cancel();
        // A second Ctrl-C force-quits a block that ignores the cancel. `exit` skips the
        // `std/external` process-group kill, so if it lands before that kill, children
        // can be left orphaned. Not under `mallops api`: it kills a run that ignores the cancel,
        // and a single Ctrl-C can arrive right after the stdin EOF it caused.
        if !cancel_on_stdin_close && tokio::signal::ctrl_c().await.is_ok() {
            std::process::exit(130);
        }
    });
    // Taken after the handlers, so that a cancel ends the wait; held until after `register:`.
    let _lock = if matches!(parse_store_kind(&cfg.store.kind)?, StoreKind::Local) {
        // The process is already in the pipeline directory, so `store.path` resolves as is.
        let path = Path::new(&cfg.store.path).join(lock_file_name("run", &cfg.name));
        let busy = format!("another run of pipeline `{}` is active", cfg.name);
        rt.block_on(lock_pipeline(&path, &busy, wait_lock, &rt_cfg.cancel))?
    } else {
        None
    };

    let started = std::time::Instant::now();
    let summary = rt.block_on(Runtime::new(rt_cfg).run(&pipeline))?;
    if let Some(path) = &metrics_file {
        write_metrics(path, &pipeline, &summary, started.elapsed());
    }

    // Every status gets a config.json; a failed write never fails the run.
    if let Err(e) = rt.block_on(write_config(&*store, &raw, &env, &summary)) {
        eprintln!(
            "warning: cannot write runs/{}/config.json: {e:#}",
            summary.run_id
        );
    }

    print_summary(&pipeline, &summary);

    if !summary.is_success() {
        anyhow::bail!("run failed");
    }

    let skipped = summary
        .nodes
        .values()
        .filter(|n| n.status == Status::Skipped)
        .count();
    let packed = cfg.inference.is_some().then(|| {
        summary
            .nodes
            .get("inference")
            .is_some_and(|n| n.status == Status::Succeeded && n.outputs.contains_key("package"))
    });
    if let Some(why) = held_back(packed, skipped) {
        println!("latest.json not updated: {why}");
        return Ok(());
    }

    let latest_key = RelPath::parse(LATEST_PATH)?;
    let bytes = latest_json(&cfg.name, &summary)?;
    rt.block_on(store.put_meta(&latest_key, &bytes))
        .context("all nodes succeeded but runs/latest.json could not be written")?;

    if let (Some(reg), Some(package)) = (&cfg.register, cfg.package_ref()) {
        rt.block_on(register_package(&*store, &reg.model, package, &summary))
            .with_context(|| {
                format!("run succeeded but register of model `{}` failed", reg.model)
            })?;
    }
    Ok(())
}

/// Why a successful run leaves `runs/latest.json` and `register:` as they are, if it does
/// (ADR-0024 D5). `packed` says, with the section `inference`, whether its node made the package:
/// then the other skipped nodes do not matter.
fn held_back(packed: Option<bool>, skipped: usize) -> Option<String> {
    match packed {
        Some(true) => None,
        Some(false) => Some("the node `inference` was skipped and made no package".to_owned()),
        None => (skipped > 0).then(|| format!("{skipped} skipped")),
    }
}

/// Registers the `<node>.<port>` package of `summary` as a new version of `model`, unless any
/// existing version already holds that package.
async fn register_package(
    store: &dyn mallops_core::ArtifactStore,
    model: &str,
    package_ref: &str,
    summary: &RunSummary,
) -> anyhow::Result<()> {
    let (node, port) = package_ref
        .split_once('.')
        .context("invalid package reference")?;
    let pkg = summary
        .nodes
        .get(node)
        .and_then(|n| n.outputs.get(port))
        .with_context(|| format!("run has no output `{package_ref}`"))?;
    let existing = mallops_core::models::load(store, model).await?;
    if let Some(v) = existing
        .as_ref()
        .and_then(|m| m.versions.iter().find(|v| v.package == *pkg))
    {
        println!(
            "{model}: package already version {}, not registered",
            v.number
        );
        return Ok(());
    }
    let n = mallops_core::models::register(store, model, pkg, Some(summary.run_id)).await?;
    println!("{model}: registered version {n}");
    Ok(())
}

/// Verifies artifact `id` in the store configured by `file`.
pub(crate) fn verify(file: &Path, id: &str) -> anyhow::Result<()> {
    let artifact_id: ArtifactId = id
        .parse()
        .with_context(|| format!("invalid artifact id `{id}`"))?;
    let cfg = PipelineConfig::from_yaml_file(file, &|n| std::env::var(n).ok())?;
    check_backends(&cfg)?;

    let store = open_existing_store(base_dir(file), &cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(store.verify(&artifact_id))?;
    println!("ok: {artifact_id}");
    Ok(())
}

#[cfg(test)]
mod tests {

    fn node(id: &'static str, status: Status, cached: bool, seconds: f64) -> NodeMetric<'static> {
        NodeMetric {
            id,
            status,
            cached,
            seconds,
        }
    }

    #[test]
    fn publishing_follows_the_inference_node_or_any_skip() {
        // With `inference`: only its package counts.
        assert_eq!(held_back(Some(true), 2), None);
        assert!(held_back(Some(false), 0).unwrap().contains("`inference`"));
        // Without: any skipped node holds it back.
        assert_eq!(held_back(None, 0), None);
        assert_eq!(held_back(None, 2).as_deref(), Some("2 skipped"));
    }

    #[test]
    fn metrics_text_is_exactly_the_exposition() {
        let nodes = [
            node("a", Status::Succeeded, true, 0.0),
            node("b", Status::Failed, false, 2.5),
            node("c", Status::Skipped, false, 0.0),
            node("d", Status::Cancelled, false, 1.0),
            node("e", Status::Succeeded, false, 3.0),
        ];
        let text = metrics_text("p\\\"\nq", 7.25, false, 1700000000, &nodes);
        let expected = r#"# HELP mallops_run_duration_seconds Wall-clock duration of the run.
# TYPE mallops_run_duration_seconds gauge
mallops_run_duration_seconds{pipeline="p\\\"\nq"} 7.25
# HELP mallops_run_success 1 if no node failed or was cancelled, else 0.
# TYPE mallops_run_success gauge
mallops_run_success{pipeline="p\\\"\nq"} 0
# HELP mallops_run_last_timestamp_seconds Unix time at which the run ended.
# TYPE mallops_run_last_timestamp_seconds gauge
mallops_run_last_timestamp_seconds{pipeline="p\\\"\nq"} 1700000000
# HELP mallops_run_nodes Nodes of the run by status (cached ones apart).
# TYPE mallops_run_nodes gauge
mallops_run_nodes{pipeline="p\\\"\nq",status="succeeded"} 1
mallops_run_nodes{pipeline="p\\\"\nq",status="failed"} 1
mallops_run_nodes{pipeline="p\\\"\nq",status="skipped"} 1
mallops_run_nodes{pipeline="p\\\"\nq",status="cancelled"} 1
mallops_run_nodes{pipeline="p\\\"\nq",status="cached"} 1
# HELP mallops_run_node_duration_seconds Duration of a node.
# TYPE mallops_run_node_duration_seconds gauge
mallops_run_node_duration_seconds{pipeline="p\\\"\nq",node="a"} 0
mallops_run_node_duration_seconds{pipeline="p\\\"\nq",node="b"} 2.5
mallops_run_node_duration_seconds{pipeline="p\\\"\nq",node="c"} 0
mallops_run_node_duration_seconds{pipeline="p\\\"\nq",node="d"} 1
mallops_run_node_duration_seconds{pipeline="p\\\"\nq",node="e"} 3
# HELP mallops_run_node_cached 1 if the node was served from the cache, else 0.
# TYPE mallops_run_node_cached gauge
mallops_run_node_cached{pipeline="p\\\"\nq",node="a"} 1
mallops_run_node_cached{pipeline="p\\\"\nq",node="b"} 0
mallops_run_node_cached{pipeline="p\\\"\nq",node="c"} 0
mallops_run_node_cached{pipeline="p\\\"\nq",node="d"} 0
mallops_run_node_cached{pipeline="p\\\"\nq",node="e"} 0
"#;
        assert_eq!(text, expected);
    }
    use super::*;

    #[test]
    fn lock_file_name_is_stable_and_a_plain_file_name() {
        let name = lock_file_name("run", "team/churn");
        assert_eq!(name, lock_file_name("run", "team/churn"));
        assert_ne!(name, lock_file_name("run", "team-churn"));
        assert!(!name.contains('/') && name.len() == "run-.lock".len() + 16);
    }

    #[test]
    fn env_refs_scans_string_values_only_and_used_env_filters() {
        let yaml = "version: 1\nname: p\nstore: { path: \"${env:SP}\" }\nblocks:\n  n: { use: core/noop, with: { a: \"${env:A}\", b: \"${env:mallops_secret_x}\" } }\n";
        let raw = raw_config(yaml, "t").unwrap();
        let read = ["SP", "A", "B", "mallops_secret_x"]
            .map(|k| (k.to_owned(), "v".to_owned()))
            .into();
        let env = used_env(&raw, read);
        assert_eq!(env.keys().collect::<Vec<_>>(), ["A"]);

        let mut names = BTreeSet::new();
        env_refs(
            &serde_json::json!({
                "${env:KEY}": "x",
                "list": ["a ${env:IN_ARRAY}", 1],
                "two": "${env:A}-${env:B}",
                "secret": "${secret:TOK}",
            }),
            &mut names,
        );
        let names: Vec<_> = names.into_iter().collect();
        assert_eq!(names, ["A", "B", "IN_ARRAY"]);
    }

    #[test]
    fn used_env_with_the_sections_skips_the_blocks_outside_build() {
        let yaml = "version: 1\nname: p\nstore: { path: \"${env:SP}\" }\n\
                    lineage: [{ sink: json, with: { x: \"${env:L}\" } }]\nblocks:\n  \
                    b: { use: core/noop, with: { a: \"${env:B}\", s: \"${env:BOTH}\" } }\n  \
                    i: { use: core/noop, with: { a: \"${env:I}\", s: \"${env:BOTH}\" } }\n  \
                    u: { use: core/noop, with: { a: \"${env:U}\" } }\n\
                    build:\n  b: {}\ninference:\n  i: {}\n";
        let raw = raw_config(yaml, "t").unwrap();
        let read = ["SP", "L", "B", "BOTH", "I", "U"]
            .map(|k| (k.to_owned(), "v".to_owned()))
            .into();
        let env = used_env(&raw, read);
        assert_eq!(env.keys().collect::<Vec<_>>(), ["B", "BOTH"]);
    }

    fn parse_cfg(yaml: &str) -> PipelineConfig {
        PipelineConfig::from_yaml_str(yaml, "test.yaml", &|_| None).unwrap()
    }

    #[test]
    fn mlflow_params_keep_env_and_secret_references_literal() {
        let src = "version: 1\nname: p\nblocks:\n  a: { use: core/noop, with: { x: \"${env:P}\", t: \"${secret:TOK}\" } }\n";
        let raw = raw_config(src, "t.yaml").unwrap();
        let params = raw_params(&raw);
        assert_eq!(params.len(), 1);
        assert_eq!(params[0].0, "a");
        assert_eq!(params[0].1["x"], "${env:P}");
        assert_eq!(params[0].1["t"], "${secret:TOK}");
    }

    #[test]
    fn run_base_dir_handles_empty_and_nested_parents() {
        assert_eq!(base_dir(Path::new("mallops.yaml")), Path::new("."));
        assert_eq!(base_dir(Path::new("sub/mallops.yaml")), Path::new("sub"));
        assert_eq!(base_dir(Path::new("/a/b/mallops.yaml")), Path::new("/a/b"));
    }

    /// The served schema lists exactly what the parsers accept, with every `with` key.
    #[test]
    fn pipeline_schema_lists_the_supported_backends() {
        let schema = pipeline_schema();
        let defs = &schema["$defs"];
        let names =
            |list: &[(&'static str, &str)]| list.iter().map(|(n, _)| *n).collect::<Vec<_>>();

        let kinds: Vec<&str> = defs["StoreConfig"]["properties"]["kind"]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["const"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, names(STORE_KINDS));
        for kind in kinds {
            assert!(parse_store_kind(kind).is_ok(), "{kind}");
        }

        let sinks = defs["LineageSinkConfig"]["oneOf"].as_array().unwrap();
        let consts: Vec<&str> = sinks
            .iter()
            .map(|v| v["properties"]["sink"]["const"].as_str().unwrap())
            .collect();
        assert_eq!(consts, names(&LINEAGE_SINKS));
        for (name, variant) in consts.into_iter().zip(sinks) {
            let with = &variant["properties"]["with"];
            let keys: BTreeSet<&str> = with["properties"]
                .as_object()
                .map(|p| p.keys().map(String::as_str).collect())
                .unwrap_or_default();
            let (parsed, required): (&[&str], &[&str]) = match name {
                "json" => (&[], &["sink"]),
                "sqlite" => (&SQLITE_KEYS, &["sink"]),
                "openlineage" => (&OPENLINEAGE_KEYS, &["sink", "with"]),
                "mlflow" => (&MLFLOW_KEYS, &["sink", "with"]),
                other => panic!("untested sink {other}"),
            };
            assert_eq!(keys, parsed.iter().copied().collect(), "{name}");
            assert_eq!(variant["required"], serde_json::json!(required), "{name}");

            // accepted with only the required `with` keys
            let minimal: serde_json::Map<_, _> = with["required"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|k| (k.as_str().unwrap().to_owned(), "http://h".into()))
                .collect();
            let lineage = serde_json::json!([{ "sink": name, "with": minimal }]);
            let yaml = format!("version: 1\nname: p\nlineage: {lineage}\nblocks: {{}}\n");
            assert!(check_backends(&parse_cfg(&yaml)).is_ok(), "{name}");
        }
    }

    #[test]
    fn run_json_sink_takes_no_options() {
        let cfg = |with: &str| {
            parse_cfg(&format!(
                "version: 1\nname: p\nlineage: [{{ sink: json, with: {with} }}]\nblocks: {{}}\n"
            ))
        };
        assert!(check_backends(&cfg("null")).is_ok());
        assert!(check_backends(&cfg("{}")).is_ok());
        let err = check_backends(&cfg("{ path: x }")).unwrap_err().to_string();
        assert!(
            err.contains("takes no options (unknown key `with.path`)"),
            "{err}"
        );
    }

    #[test]
    fn run_check_backends_accepts_supported_and_rejects_unknown() {
        let local_default = parse_cfg("version: 1\nname: p\nblocks: {}\n");
        assert!(check_backends(&local_default).is_ok());

        let mem_off =
            parse_cfg("version: 1\nname: p\nstore: { kind: memory }\nlineage: off\nblocks: {}\n");
        assert!(check_backends(&mem_off).is_ok());

        let bad_store = parse_cfg("version: 1\nname: p\nstore: { kind: s3 }\nblocks: {}\n");
        let err = check_backends(&bad_store).unwrap_err().to_string();
        assert!(err.contains("s3"), "{err}");

        let sqlite = parse_cfg(
            "version: 1\nname: p\nlineage: [{ sink: sqlite, with: { path: l.db } }]\nblocks: {}\n",
        );
        assert!(check_backends(&sqlite).is_ok());

        let bad_sink = parse_cfg(
            "version: 1\nname: p\nlineage: [{ sink: json }, { sink: kafka }]\nblocks: {}\n",
        );
        let err = check_backends(&bad_sink).unwrap_err().to_string();
        assert!(err.contains("kafka"), "{err}");
        assert!(err.contains("`openlineage`"), "{err}");
    }

    fn openlineage_err(with: &str) -> String {
        let cfg = parse_cfg(&format!(
            "version: 1\nname: p\nlineage: [{{ sink: openlineage, with: {with} }}]\nblocks: {{}}\n"
        ));
        check_backends(&cfg).unwrap_err().to_string()
    }

    #[test]
    fn run_openlineage_parser() {
        let ok = parse_cfg(
            "version: 1\nname: p\nlineage: [{ sink: openlineage, with: { url: \"https://h/api/v1/lineage\", api_key_secret: K } }]\nblocks: {}\n",
        );
        assert!(check_backends(&ok).is_ok());
        let local = parse_cfg(
            "version: 1\nname: p\nlineage: [{ sink: openlineage, with: { url: \"http://localhost:5000/api/v1/lineage\", api_key_secret: K } }]\nblocks: {}\n",
        );
        assert!(check_backends(&local).is_ok());

        let err = openlineage_err("{ url: \"not a url\" }");
        assert!(
            err.contains("not a valid URL") && !err.contains("not a url"),
            "{err}"
        );
        assert!(openlineage_err("{ }").contains("needs `with.url`"));
        let err = openlineage_err("{ url: \"http://h/x\", colour: red }");
        assert!(err.contains("`with.colour`"), "{err}");
        let err = openlineage_err("{ url: \"http://example.com/x\", api_key_secret: K }");
        assert!(err.contains("https"), "{err}");
        assert!(
            openlineage_err("{ url: \"http://h/x\", timeout_secs: 0 }").contains("timeout_secs")
        );
    }

    fn mlflow_err(with: &str) -> String {
        let cfg = parse_cfg(&format!(
            "version: 1\nname: p\nlineage: [{{ sink: mlflow, with: {with} }}]\nblocks: {{}}\n"
        ));
        check_backends(&cfg).unwrap_err().to_string()
    }

    #[test]
    fn run_mlflow_parser() {
        for with in [
            "{ tracking_uri: \"https://h/mlflow\", token_secret: K }",
            "{ tracking_uri: \"http://localhost:5000\", experiment: e, token_secret: K }",
        ] {
            let ok = parse_cfg(&format!(
                "version: 1\nname: p\nlineage: [{{ sink: mlflow, with: {with} }}]\nblocks: {{}}\n"
            ));
            assert!(check_backends(&ok).is_ok(), "{with}");
        }
        let err = mlflow_err("{ tracking_uri: \"not a url\" }");
        assert!(
            err.contains("not a valid URL") && !err.contains("not a url"),
            "{err}"
        );
        assert!(mlflow_err("{ }").contains("needs `with.tracking_uri`"));
        assert!(
            mlflow_err("{ tracking_uri: \"http://h\", colour: red }").contains("`with.colour`")
        );
        let err = mlflow_err("{ tracking_uri: \"http://example.com\", token_secret: K }");
        assert!(err.contains("https"), "{err}");
        assert!(
            mlflow_err("{ tracking_uri: \"http://h\", timeout_secs: 0 }").contains("timeout_secs")
        );
        assert!(
            mlflow_err("{ tracking_uri: \"http://h\", experiment: \"${secret:E}\" }")
                .contains("secret")
        );
    }

    #[test]
    fn run_object_store_kind_opens_memory_url_and_rejects_credentials() {
        let ok = parse_cfg(
            "version: 1\nname: p\nstore: { kind: object, path: \"memory://\" }\nblocks: {}\n",
        );
        assert_eq!(check_backends(&ok).is_ok(), cfg!(feature = "store-remote"));
        #[cfg(feature = "store-remote")]
        {
            assert!(open_store(Path::new("."), &ok).is_ok());
            let secret = "s3://AKIDEXAMPLE:topsecret@bucket/p";
            let bad = parse_cfg(&format!(
                "version: 1\nname: p\nstore: {{ kind: object, path: \"{secret}\" }}\nblocks: {{}}\n"
            ));
            let err = open_store(Path::new("."), &bad).err().unwrap().to_string();
            assert!(err.contains("credentials"), "{err}");
            assert!(
                !err.contains("topsecret") && !err.contains("AKIDEXAMPLE"),
                "{err}"
            );
        }
    }

    #[cfg(feature = "store-remote")]
    #[test]
    fn run_object_store_rerun_is_full_cache_hit() {
        let yaml = "version: 1\nname: p\nblocks:\n  z:\n    use: core/noop\n  a:\n    use: core/noop\n    in:\n      in: z.out\n";
        let cfg = PipelineConfig::from_yaml_str(yaml, "t.yaml", &|_| None).unwrap();
        let pipeline = cfg.validate(&crate::registry().unwrap()).unwrap();
        let store: Arc<dyn ArtifactStore> = Arc::new(
            mallops_std::store::ObjectArtifactStore::from_url("memory://bucket/pfx").unwrap(),
        );
        let rt = tokio::runtime::Runtime::new().unwrap();
        let go = || {
            let mut c = RuntimeConfig::new(Arc::clone(&store));
            c.lineage = build_lineage(
                pipeline.config(),
                pipeline.config(),
                &BTreeMap::new(),
                &store,
            )
            .unwrap();
            rt.block_on(Runtime::new(c).run(&pipeline)).unwrap()
        };
        let first = go();
        assert!(first.is_success() && first.nodes.values().all(|n| !n.cached));
        let second = go();
        assert!(second.is_success());
        assert!(second.nodes.values().all(|n| n.cached), "{second:?}");
    }
}
