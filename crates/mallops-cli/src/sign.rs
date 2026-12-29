//! `mallops sign`: sign a `package` artifact with an ed25519 key (issue #210, ADR-0020). The
//! package is chosen as for `mallops serve`.

use std::path::Path;

use anyhow::Context as _;
use mallops_core::{EnvSecretProvider, SecretProvider as _};

use crate::run::{base_dir, open_existing_store, require_persistent};

/// Options of `mallops sign`.
#[derive(clap::Args)]
pub(crate) struct Args {
    /// Package artifact id or `model:<name>@<version|stage>`. Default: the pipeline's package in the
    /// latest successful run (`inference.package`, or `serve.package` in the form of 0.2).
    package: Option<String>,
    /// Sign with the ed25519 private key (PKCS#8 PEM) read from `MALLOPS_SECRET_<NAME>`.
    #[arg(long, value_name = "NAME")]
    key_secret: String,
}

/// Signs a package of the pipeline `file` and stores the signature.
pub(crate) fn sign(file: &Path, args: &Args) -> anyhow::Result<()> {
    let pipeline = crate::load(file)?;
    let cfg = pipeline.config();
    require_persistent(cfg, "sign")?;
    let store = open_existing_store(base_dir(file), cfg)?;
    let key = EnvSecretProvider.get(&args.key_secret)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        let (reference, id) =
            mallops_edge::resolve_package(cfg, &*store, args.package.as_deref()).await?;
        let artifact = store.get(&id).await?.context("package vanished")?;
        // ponytail: refused until `sign` can show what such a package runs (#294).
        anyhow::ensure!(
            artifact.manifest().flavor.as_deref() != Some(mallops_std::GRAPH_FLAVOR),
            "package {id} was built from the `inference:` section (flavor `mallops-graph`): \
             signing it is not supported yet"
        );
        let key_id = mallops_std::signing::sign(&*store, &id, &key).await?;
        let flavor = artifact.manifest().flavor.as_deref().unwrap_or("none");
        println!("signed {reference}\nid: {id}\nflavor: {flavor}\nkey: {key_id}");
        Ok(())
    })
}
