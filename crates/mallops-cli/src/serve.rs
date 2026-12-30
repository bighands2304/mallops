//! `mallops serve`: HTTP, gRPC or MQTT inference over a `package` artifact (issues #17, #37, #129).
//! The command itself lives in `mallops-edge`; here the pipeline file is read and its store opened.

use std::path::Path;

use mallops_core::config::PipelineConfig;
pub(crate) use mallops_edge::Args;

use crate::run::{base_dir, open_existing_store, require_persistent};

/// Reads `file`, opens its store and runs [`mallops_edge::serve`]. Only a file of the form of
/// 0.2 is validated (ADR-0024 D16).
pub(crate) fn serve(file: &Path, args: &Args) -> anyhow::Result<()> {
    let env = |n: &str| std::env::var(n).ok();
    let cfg = PipelineConfig::from_yaml_file_for_serving(file, &env)?;
    let validated;
    let cfg = if cfg.has_sections() {
        &cfg
    } else {
        validated = crate::validate_config(file, cfg)?;
        validated.config()
    };
    require_persistent(cfg, "serve")?;
    let store = open_existing_store(base_dir(file), cfg)?;
    mallops_edge::serve(cfg, store, args)
}

#[cfg(test)]
mod tests {
    #[test]
    fn cli_serve_rejects_serve_under_blocks() {
        // a `serve` entry placed under `blocks:` is rejected by the loader `serve` uses.
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        std::fs::write(
            &file,
            "version: 1\nname: p\nblocks:\n  serve: { package: package.package, port: 8080 }\n",
        )
        .unwrap();
        let e = crate::load(&file).unwrap_err().to_string();
        assert!(e.contains("blocks.serve: unknown field `package`"), "{e}");
    }
}
