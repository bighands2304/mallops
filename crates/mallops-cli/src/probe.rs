//! Hidden `mallops __probe-sources`: the fingerprint of every source node, for the trigger
//! scheduler of `mallops api --triggers` (issue #252).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context as _;
use mallops_core::{
    CachePolicy, CancelSource, Context, Digest, EnvSecretProvider, RunId, ValidatedNode,
};
use serde::Serialize;

use crate::run::{base_dir, check_backends, open_store, require_persistent};

/// One source node in the output.
#[derive(Serialize)]
struct Source {
    /// BLAKE3 hex of `use` and `with`: changes when the node changes in `mallops.yaml`.
    key: String,
    /// Hex of the `extra_hash` of the block's cache policy, when the node is observable.
    fingerprint: Option<String>,
    /// Why there is no fingerprint.
    error: Option<String>,
}

/// Removes the directory on drop, also on an error path.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Compact canonical JSON with object keys sorted at every level (independent of `preserve_order`).
fn write_canonical(out: &mut String, value: &serde_json::Value) {
    match value {
        serde_json::Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(out, item);
            }
            out.push(']');
        }
        serde_json::Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_unstable_by_key(|(k, _)| *k);
            out.push('{');
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).unwrap_or_default());
                out.push(':');
                write_canonical(out, v);
            }
            out.push('}');
        }
        other => out.push_str(&serde_json::to_string(other).unwrap_or_default()),
    }
}

/// `use` and the canonical `with`: changes when the node definition changes in `mallops.yaml`.
fn node_key(node: &ValidatedNode) -> String {
    let mut with = String::new();
    write_canonical(&mut with, &node.config.with);
    Digest::hash(format!("{}\n{with}", node.config.r#use).as_bytes()).to_hex()
}

/// Prints `{"sources": {…}}` for the nodes of `file` without inputs.
pub(crate) fn probe_sources(file: &Path) -> anyhow::Result<()> {
    let pipeline = crate::load(file)?;
    let cfg = pipeline.config();
    check_backends(cfg)?;
    if cfg.register.is_some() {
        require_persistent(cfg, "register:")?;
    }
    // Like `run`: relative paths in block configs resolve against the pipeline directory.
    let dir = base_dir(file);
    std::env::set_current_dir(dir)
        .with_context(|| format!("cannot enter pipeline directory {}", dir.display()))?;
    let store = open_store(Path::new("."), cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    // The runtime's default `workdir_root`.
    let root = std::env::temp_dir();

    let mut sources = BTreeMap::new();
    for node in pipeline.nodes().iter().filter(|n| n.config.r#in.is_empty()) {
        let key = node_key(node);
        let (fingerprint, error) = if node.config.cache == Some(false) {
            (None, Some("cache disabled".to_string()))
        } else {
            let run_id = RunId::new();
            let dir_path = root.join(format!("mallops-probe-{run_id}-{}", node.id));
            std::fs::create_dir(&dir_path)
                .with_context(|| format!("cannot create probe workdir {}", dir_path.display()))?;
            let workdir = TempDir(dir_path);
            let ctx = Context::new(
                run_id,
                std::fs::canonicalize(&workdir.0)?,
                Arc::clone(&store),
                node.config.with.clone(),
                CancelSource::new().token(),
                Arc::new(EnvSecretProvider),
            );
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
    println!("{}", serde_json::json!({ "sources": sources }));
    Ok(())
}
