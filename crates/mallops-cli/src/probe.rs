//! Hidden `mallops __probe-sources`: the fingerprint of every source node, for the trigger
//! scheduler of `mallops api --triggers` (issue #252).

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context as _;
use mallops_core::{
    CachePolicy, CancelSource, Context, Digest, EnvSecretProvider, RunId, ValidatedNode,
};
use serde::{Deserialize, Serialize};

use crate::run::{base_dir, check_backends, open_store, require_persistent};

/// Output of `mallops __probe-sources`: one entry per source node.
#[derive(Serialize, Deserialize)]
pub(crate) struct Reading {
    pub(crate) sources: BTreeMap<String, Source>,
}

/// One source node in the output.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Source {
    /// BLAKE3 hex of `use`, `cache` and `with`: changes when the node changes in `mallops.yaml`.
    pub(crate) key: String,
    /// Hex of the `extra_hash` of the block's cache policy, when the node is observable.
    pub(crate) fingerprint: Option<String>,
    /// Why there is no fingerprint.
    pub(crate) error: Option<String>,
}

/// Removes the directory on drop, also on an error path.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `use`, `cache` and `with`: changes when the node definition changes in `mallops.yaml`.
fn node_key(node: &ValidatedNode) -> String {
    let with = serde_json::to_string(&node.config.with).unwrap_or_default();
    let cache = node.config.cache.unwrap_or(true);
    Digest::hash(format!("{}\n{cache}\n{with}", node.config.r#use).as_bytes()).to_hex()
}

/// Remote `std/ingest.csv` / `std/ingest.parquet` without `cache_by: etag` would download the whole
/// object on every probe.
fn is_remote_content(node: &ValidatedNode) -> bool {
    matches!(
        node.block.spec().id.as_ref(),
        "std/ingest.csv" | "std/ingest.parquet"
    ) && node
        .config
        .with
        .get("path")
        .and_then(|v| v.as_str())
        .is_some_and(|p| p.contains("://"))
        && node.config.with.get("cache_by").and_then(|v| v.as_str()) != Some("etag")
}

/// Whether the probe observes a node: one without inputs, except the automatic node of the
/// section `inference` (in the form of 0.2 a block may have that id).
fn is_source(inference: bool, id: &str, no_inputs: bool) -> bool {
    no_inputs && !(inference && id == "inference")
}

/// Fixed workdir per pipeline under the system temp dir, so a killed probe leaves at most one
/// directory cleaned up at the start of the next probe.
fn probe_workdir(canonical_file: &Path) -> PathBuf {
    let hash = Digest::hash(canonical_file.as_os_str().as_encoded_bytes()).to_hex();
    std::env::temp_dir().join(format!("mallops-probe-{}", &hash[..16]))
}

/// Prints `{"sources": {…}}` for the nodes of `file` without inputs.
pub(crate) fn probe_sources(file: &Path) -> anyhow::Result<()> {
    let pipeline = crate::load(file)?;
    let cfg = pipeline.config();
    check_backends(cfg)?;
    if cfg.register.is_some() {
        require_persistent(cfg, "register:")?;
    }
    let canonical = std::fs::canonicalize(file)
        .with_context(|| format!("cannot resolve pipeline file {}", file.display()))?;
    // Like `run`: relative paths in block configs resolve against the pipeline directory.
    let dir = base_dir(file);
    std::env::set_current_dir(dir)
        .with_context(|| format!("cannot enter pipeline directory {}", dir.display()))?;
    let store = open_store(Path::new("."), cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;

    let root = probe_workdir(&canonical);
    match std::fs::remove_dir_all(&root) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => {
            return Err(e)
                .with_context(|| format!("cannot clean probe workdir {}", root.display()));
        }
    }
    std::fs::create_dir_all(&root)
        .with_context(|| format!("cannot create probe workdir {}", root.display()))?;
    let workdir = TempDir(root);

    let mut sources = BTreeMap::new();
    let inference = cfg.inference.is_some();
    for node in pipeline
        .nodes()
        .iter()
        .filter(|n| is_source(inference, &n.id, n.config.r#in.is_empty()))
    {
        let key = node_key(node);
        let (fingerprint, error) = if node.config.cache == Some(false) {
            (None, Some("cache disabled".to_string()))
        } else if is_remote_content(node) {
            (
                None,
                Some("remote source is not watched without `cache_by: etag`".to_string()),
            )
        } else {
            let dir_path = workdir.0.join(&node.id);
            std::fs::create_dir(&dir_path)
                .with_context(|| format!("cannot create probe workdir {}", dir_path.display()))?;
            let ctx = Context::new(
                RunId::new(),
                std::fs::canonicalize(&dir_path)?,
                Arc::clone(&store),
                node.config.with.clone(),
                CancelSource::new().token(),
                Arc::new(EnvSecretProvider),
            )
            .with_node_id(&node.id);
            match rt.block_on(node.block.cache_policy(&ctx)) {
                Ok(CachePolicy::Deterministic {
                    extra_hash: Some(h),
                }) => (Some(h.to_hex()), None),
                Ok(_) => (
                    None,
                    Some("the node is not observable: its cache policy has no extra_hash".into()),
                ),
                Err(e) => (None, Some(e.to_string())),
            }
        };
        sources.insert(
            node.id.clone(),
            Source {
                key,
                fingerprint,
                error,
            },
        );
    }
    println!("{}", serde_json::to_string(&Reading { sources })?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_automatic_node_is_not_a_source() {
        assert!(!is_source(true, "inference", true));
        assert!(is_source(false, "inference", true));
        assert!(is_source(true, "raw", true));
        assert!(!is_source(true, "raw", false));
    }
}
