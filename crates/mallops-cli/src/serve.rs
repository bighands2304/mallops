//! `mallops serve`: HTTP, gRPC or MQTT inference over a `package` artifact (issues #17, #37, #129).
//! The command itself lives in `mallops-edge`; here the pipeline is validated and its store opened.

use std::path::Path;

pub(crate) use mallops_edge::Args;

use crate::run::{base_dir, open_existing_store, require_persistent};

/// Validates `file`, opens its store and runs [`mallops_edge::serve`].
pub(crate) fn serve(file: &Path, args: &Args) -> anyhow::Result<()> {
    let pipeline = crate::load(file)?;
    let cfg = pipeline.config();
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
