use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context, Digest, Error,
    Inputs, Port, ResolvedPorts, Stage,
};

use super::config::ExternalConfig;
use super::contract::{
    self, CONFIG_FILE, ConfigFile, INPUTS_FILE, InputEntry, InputsFile, PROTOCOL_VERSION,
};
use super::files::{hash_files, read_files};
use super::process::{ChildSpec, run_child};
use super::step::{self, FILES_DIR, ROWS_FLAVOR, STATE_DIR, io_err};
use crate::ingest::DATA_FILE;
use crate::is_port_name;

/// Default `log_cap_bytes` (per stream).
pub(crate) const DEFAULT_LOG_CAP: usize = 1024 * 1024;

/// Declared ports, all required; `flavor` is set on every `model` port, `dataset`/`features`
/// outputs default to `parquet`, and `files` without a `model` output adds `step`
/// (`transform`, format `dir`, flavor `mallops-rows`).
fn ports(cfg: &ExternalConfig) -> ResolvedPorts {
    let inputs = cfg
        .inputs
        .iter()
        .map(|(name, kind)| match &cfg.flavor {
            Some(f) if *kind == ArtifactKind::Model => {
                Port::new(name.clone(), *kind).with_flavor(f.clone())
            }
            _ => Port::new(name.clone(), *kind),
        })
        .collect();
    let mut outputs: Vec<Port> = cfg
        .outputs
        .iter()
        .map(|(name, spec)| {
            let kind = spec.kind();
            let mut port = Port::new(name.clone(), kind);
            if let Some(fmt) = spec.format() {
                port = port.with_format(fmt.to_owned());
            }
            if kind == ArtifactKind::Model
                && let Some(f) = &cfg.flavor
            {
                port = port.with_flavor(f.clone());
            }
            port
        })
        .collect();
    if !cfg.files.is_empty() && !cfg.has_model_output() {
        outputs.push(
            Port::new("step", ArtifactKind::Transform)
                .with_format("dir")
                .with_flavor(ROWS_FLAVOR),
        );
    }
    ResolvedPorts::new(inputs, outputs)
}

/// argv with `./` and `../` arguments made absolute against `pipeline_dir` (D13-8), rebuilt
/// from their components so the separators are native on every OS.
pub(crate) fn argv(cfg: &ExternalConfig, pipeline_dir: &Path) -> Result<Vec<String>, Error> {
    cfg.command
        .iter()
        .map(|arg| {
            if arg.starts_with("./") || arg.starts_with("../") {
                let rel = Path::new(arg)
                    .components()
                    .filter(|c| *c != Component::CurDir);
                path_string(&pipeline_dir.join(rel.collect::<PathBuf>()))
            } else {
                Ok(arg.clone())
            }
        })
        .collect()
}

/// The child's environment without secrets (D13-4): `PATH` (+ `SYSTEMROOT` on Windows),
/// `MALLOPS_PIPELINE_DIR` (only when `files` is empty), then each `env` name found by `lookup`
/// (unset names are skipped).
pub(crate) fn child_env(
    cfg: &ExternalConfig,
    pipeline_dir: &Path,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<(String, String)>, Error> {
    let fixed: &[&str] = if cfg!(windows) {
        &["PATH", "SYSTEMROOT"]
    } else {
        &["PATH"]
    };
    let mut env: Vec<(String, String)> = fixed
        .iter()
        .copied()
        .chain(cfg.env.iter().map(String::as_str))
        .filter_map(|name| lookup(name).map(|v| (name.to_owned(), v)))
        .collect();
    if cfg.files.is_empty() {
        env.push(("MALLOPS_PIPELINE_DIR".into(), path_string(pipeline_dir)?));
    }
    Ok(env)
}

fn path_string(path: &Path) -> Result<String, Error> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| Error::Runtime(format!("path is not UTF-8: {}", path.display())))
}

/// BLAKE3 of each watched file's path and content, in path order (D13-10).
fn hash_watch_files(files: &[PathBuf]) -> Result<Digest, Error> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"mallops/external/watch_files/v1");
    for path in files.iter().collect::<BTreeSet<_>>() {
        // Before `open`: a FIFO would block it, a directory fails it on Windows.
        if !std::fs::metadata(path).map_err(io_err(path))?.is_file() {
            return Err(Error::Runtime(format!(
                "watch_files: {} is not a regular file",
                path.display()
            )));
        }
        let mut file = std::fs::File::open(path).map_err(io_err(path))?;
        let meta = file.metadata().map_err(io_err(path))?;
        if !meta.is_file() {
            return Err(Error::Runtime(format!(
                "watch_files: {} is not a regular file",
                path.display()
            )));
        }
        let name = path.as_os_str().as_encoded_bytes();
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name);
        hasher.update(&meta.len().to_le_bytes());
        // Streamed: a large watched file is never held in memory.
        hasher.update_reader(&mut file).map_err(io_err(path))?;
    }
    Ok(Digest::from_bytes(*hasher.finalize().as_bytes()))
}

/// Sets or clears the read-only flag of every file under `dir`; directories stay writable.
pub(crate) fn set_files_readonly(dir: &Path, readonly: bool) -> Result<(), Error> {
    for entry in std::fs::read_dir(dir).map_err(io_err(dir))? {
        let path = entry.map_err(io_err(dir))?.path();
        let meta = std::fs::symlink_metadata(&path).map_err(io_err(&path))?;
        if meta.is_dir() {
            set_files_readonly(&path, readonly)?;
        } else if meta.is_file() {
            let mut perms = meta.permissions();
            // Clearing it only touches our own copies, inside the private (0o700) workdir.
            perms.set_readonly(readonly);
            std::fs::set_permissions(&path, perms).map_err(io_err(&path))?;
        }
    }
    Ok(())
}

/// Makes the files under `inputs/` writable again on drop, whatever the outcome of the run:
/// Windows cannot delete read-only files, so the run workdir cleanup would fail.
pub(crate) struct WritableOnDrop(pub(crate) PathBuf);

impl Drop for WritableOnDrop {
    fn drop(&mut self) {
        let _ = set_files_readonly(&self.0, false);
    }
}

/// Last `max` bytes of `s` (on a char boundary).
fn tail(s: &str, max: usize) -> &str {
    let mut start = s.len().saturating_sub(max);
    while !s.is_char_boundary(start) {
        start += 1;
    }
    &s[start..]
}

/// Bytes of stderr quoted in the error of a failed command.
const STDERR_TAIL: usize = 4096;

/// Schema of [`ExternalConfig`], with a user-facing description of the port kinds.
#[cfg(feature = "schema")]
fn config_schema() -> serde_json::Value {
    let mut schema = crate::schema_of::<ExternalConfig>();
    let inputs_kind = &mut schema["properties"]["inputs"]["additionalProperties"]["description"];
    assert!(
        inputs_kind.is_string(),
        "no `inputs` kind in the external schema"
    );
    *inputs_kind = "Artifact kind of the port.".into();

    let outputs_variants = &mut schema["properties"]["outputs"]["additionalProperties"]["anyOf"];
    let kind_variant = &mut outputs_variants[0]["description"];
    assert!(
        kind_variant.is_string(),
        "no `outputs` kind variant in the external schema"
    );
    *kind_variant = "Artifact kind of the port.".into();

    let detail_kind = &mut outputs_variants[1]["properties"]["kind"]["description"];
    assert!(
        detail_kind.is_string(),
        "no `outputs` detailed kind in the external schema"
    );
    *detail_kind = "Artifact kind of the port.".into();
    schema
}

/// The `std/external` block.
pub(crate) struct External {
    spec: BlockSpec,
    /// Where `with.files` are read from; `None` uses the working directory (`mallops.yaml`).
    #[cfg(test)]
    root: Option<PathBuf>,
}

impl External {
    pub(crate) fn new() -> Self {
        // No static ports: they come from `with.inputs` / `with.outputs`.
        let spec = BlockSpec::new("std/external", "0.2.0", Stage::Custom);
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(config_schema());
        Self {
            spec,
            #[cfg(test)]
            root: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_root(root: PathBuf) -> Self {
        Self {
            root: Some(root),
            ..Self::new()
        }
    }

    fn files_root(&self) -> Result<PathBuf, Error> {
        #[cfg(test)]
        if let Some(root) = &self.root {
            return Ok(root.clone());
        }
        std::env::current_dir()
            .map_err(|e| Error::Runtime(format!("cannot resolve the pipeline dir: {e}")))
    }
}

impl Block for External {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> {
        ExternalConfig::parse(config)
            .map(|_| ())
            .map_err(Error::Validation)
    }

    fn resolve_ports(&self, config: &serde_json::Value) -> Result<ResolvedPorts, Error> {
        Ok(ports(
            &ExternalConfig::parse(config).map_err(Error::Validation)?,
        ))
    }

    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async move {
            let cfg = ExternalConfig::parse(ctx.config()).map_err(Error::Validation)?;
            if !cfg.files.is_empty() {
                let root = self.files_root()?;
                let files = read_files(&root, &cfg.files, "")?;
                return Ok(CachePolicy::Deterministic {
                    extra_hash: Some(hash_files(&files)),
                });
            }
            if cfg.watch_files.is_empty() {
                return Ok(CachePolicy::Uncacheable);
            }
            // ponytail: sync reads (streamed) on the async thread, a handful of watched files.
            Ok(CachePolicy::Deterministic {
                extra_hash: Some(hash_watch_files(&cfg.watch_files)?),
            })
        })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let cfg = ExternalConfig::parse(ctx.config()).map_err(Error::Validation)?;
            let has_files = !cfg.files.is_empty();
            // ponytail: sync fs calls on the async thread, a handful of small files and dirs.
            let workdir = ctx.workdir();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(workdir, std::fs::Permissions::from_mode(0o700))
                    .map_err(io_err(workdir))?;
            }
            // Already absolute; no `canonicalize`, its `\\?\` prefix on Windows disables `/`
            // and `..` handling in the paths joined to it.
            let cwd = self.files_root()?;

            let files = if has_files {
                let files = read_files(&cwd, &cfg.files, "")?;
                step::write_files(&workdir.join(FILES_DIR), &files, true)?;
                let state_dir = workdir.join(STATE_DIR);
                std::fs::create_dir_all(&state_dir).map_err(io_err(&state_dir))?;
                files
            } else {
                BTreeMap::new()
            };

            let inputs_dir = workdir.join("inputs");
            std::fs::create_dir_all(&inputs_dir).map_err(io_err(&inputs_dir))?;
            let _writable = WritableOnDrop(inputs_dir.clone());
            let mut entries = BTreeMap::new();
            let mut input_schemas = BTreeMap::new();
            for (port, artifact) in inputs.iter() {
                // Library callers bypass the pipeline validation: never join an unchecked name.
                if !is_port_name(port) {
                    return Err(Error::Runtime(format!("invalid input port name `{port}`")));
                }
                let rel = format!("inputs/{port}");
                let dest = inputs_dir.join(port);
                ctx.store().fetch(&artifact.id(), &dest).await?;
                set_files_readonly(&dest, true)?;
                if (has_files || cfg.columns.is_some())
                    && artifact.manifest().format == "parquet"
                    && matches!(
                        artifact.manifest().kind,
                        ArtifactKind::Dataset | ArtifactKind::Features
                    )
                {
                    let schema = step::parquet_schema(&dest.join(DATA_FILE)).map_err(|e| {
                        Error::Runtime(format!(
                            "input `{port}`: `{DATA_FILE}` is not a readable Parquet file: {e}"
                        ))
                    })?;
                    input_schemas.insert(port.to_owned(), schema);
                }
                entries.insert(
                    port.to_owned(),
                    InputEntry {
                        id: artifact.id().to_hex(),
                        path: rel,
                        manifest: artifact.manifest().clone(),
                    },
                );
            }
            step::check_columns_against_inputs(&cfg, &input_schemas)?;

            let inputs_file = InputsFile {
                protocol_version: PROTOCOL_VERSION,
                inputs: entries,
            };
            let config_file = ConfigFile {
                protocol_version: PROTOCOL_VERSION,
                phase: "build",
                flavor: cfg.flavor.clone(),
                params: cfg.params.clone().unwrap_or_else(|| serde_json::json!({})),
                run_id: Some(ctx.run_id().to_string()),
                input_columns: None,
            };
            write_json(&workdir.join(INPUTS_FILE), &inputs_file)?;
            write_json(&workdir.join(CONFIG_FILE), &config_file)?;

            let secret_env = cfg
                .secrets
                .iter()
                .map(|name| Ok((name.clone(), ctx.secret(name)?)))
                .collect::<Result<Vec<_>, Error>>()?;
            let argv_base = if has_files {
                workdir.join(FILES_DIR)
            } else {
                cwd.clone()
            };
            let spec = ChildSpec {
                argv: argv(&cfg, &argv_base)?,
                cwd: workdir.to_path_buf(),
                env: child_env(&cfg, &cwd, &|name| std::env::var(name).ok())?,
                secret_env,
                timeout: cfg.timeout_secs.map(Duration::from_secs),
                log_cap: cfg.log_cap_bytes.unwrap_or(DEFAULT_LOG_CAP),
            };
            let program = spec.argv[0].clone();
            let out = run_child(spec, ctx.cancel()).await?;
            for (stream, text, truncated) in [
                ("stdout", &out.stdout, out.truncated[0]),
                ("stderr", &out.stderr, out.truncated[1]),
            ] {
                if !text.is_empty() {
                    tracing::info!(program = %program, stream, truncated, "{text}");
                }
            }
            if !out.status.success() {
                return Err(Error::Runtime(format!(
                    "`{program}` failed ({}); stderr tail:\n{}",
                    out.status,
                    tail(&out.stderr, STDERR_TAIL)
                )));
            }
            let outputs_file = contract::read_outputs(workdir)?;
            if has_files && outputs_file.outputs.contains_key("step") {
                return Err(Error::Runtime(
                    "outputs.json: output `step` is reserved when `files` is set".into(),
                ));
            }
            if has_files {
                // `state/` is moved into the `step` output.
                for (port, entry) in &outputs_file.outputs {
                    let path = entry.path.trim_start_matches("./");
                    if path.split('/').next() == Some(STATE_DIR) {
                        return Err(Error::Runtime(format!(
                            "output `{port}`: output path `{}`: outputs must not be in \
                             `{STATE_DIR}/`, which goes into the package",
                            entry.path
                        )));
                    }
                }
            }
            let outcome = outputs_file.into_outcome(workdir, cfg.flavor.as_deref())?;
            match outcome {
                BlockOutcome::Produced(mut drafts) => {
                    let output_schemas = step::check_parquet_outputs(&cfg, &drafts)?;
                    step::check_target_in_schemas(
                        cfg.target.as_deref(),
                        inputs.iter().count(),
                        &drafts,
                        &input_schemas,
                        &output_schemas,
                    )?;
                    if has_files && !cfg.has_model_output() {
                        let step_draft = step::build_step(
                            workdir,
                            ctx.config(),
                            cfg.target.as_deref(),
                            &files,
                            &input_schemas,
                            &output_schemas,
                        )?;
                        drafts = drafts.with("step", step_draft);
                    }
                    Ok(BlockOutcome::Produced(drafts))
                }
                BlockOutcome::Skipped { reason, outputs } => {
                    step::check_parquet_outputs(&cfg, &outputs)?;
                    Ok(BlockOutcome::Skipped { reason, outputs })
                }
                other => Ok(other),
            }
        })
    }
}

fn write_json(path: &Path, value: &impl serde::Serialize) -> Result<(), Error> {
    let bytes = serde_json::to_vec_pretty(value)
        .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))?;
    std::fs::write(path, bytes).map_err(io_err(path))
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::sync::Arc;

    use mallops_core::{
        Artifact, ArtifactStore, CancelSource, Manifest, MemorySecretProvider, MemoryStore,
        PayloadSource, RunId, ValidationError,
    };
    use serde_json::json;

    use super::*;

    const PYTHON: &str = if cfg!(windows) { "python" } else { "python3" };

    fn config_errs(config: serde_json::Value) -> Vec<ValidationError> {
        match External::new().validate_config(&config) {
            Err(Error::Validation(errs)) => errs,
            other => panic!("expected Error::Validation for {config}, got {other:?}"),
        }
    }

    fn config_err(config: serde_json::Value) -> String {
        config_errs(config)
            .into_iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join("; ")
    }

    fn with(extra: serde_json::Value) -> serde_json::Value {
        let mut cfg = json!({
            "command": ["python", "./train.py"],
            "inputs": { "train": "features" },
            "outputs": { "model": "model" },
        });
        cfg.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        cfg
    }

    #[test]
    fn external_spec_is_static_and_portless() {
        let block = External::new();
        let spec = block.spec();
        assert_eq!(spec.id, "std/external");
        assert_eq!(spec.version, "0.2.0");
        assert_eq!(spec.stage, Stage::Custom);
        assert!(spec.inputs.is_empty() && spec.outputs.is_empty());
    }

    #[test]
    fn external_hash_watch_files_golden() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.txt");
        let b = dir.path().join("b.txt");
        std::fs::write(&a, b"alpha").unwrap();
        std::fs::write(&b, b"beta").unwrap();
        let mut h = blake3::Hasher::new();
        h.update(b"mallops/external/watch_files/v1");
        for (path, content) in [(&a, &b"alpha"[..]), (&b, &b"beta"[..])] {
            let name = path.to_str().unwrap().as_bytes();
            h.update(&(name.len() as u64).to_le_bytes());
            h.update(name);
            h.update(&(content.len() as u64).to_le_bytes());
            h.update(content);
        }
        let expected = Digest::from_bytes(*h.finalize().as_bytes());
        // input order must not matter
        assert_eq!(hash_watch_files(&[b.clone(), a.clone()]).unwrap(), expected);
        assert_eq!(hash_watch_files(&[a, b]).unwrap(), expected);
    }

    #[test]
    fn external_validate_config_accepts_full_config() {
        let cfg = with(json!({
            "flavor": "onnx", "params": { "lr": 0.1 }, "env": ["HOME", "CUDA_VISIBLE_DEVICES"],
            "secrets": ["HF_TOKEN"], "timeout_secs": 60, "request_timeout_secs": 15,
            "log_cap_bytes": 10, "watch_files": ["train.py"], "inputs": { "data": "dataset" },
            "outputs": { "model": "model", "report_1": "metrics" },
            "columns": ["x"], "target": "y",
        }));
        External::new().validate_config(&cfg).unwrap();
    }

    #[test]
    fn external_validate_config_command() {
        assert!(config_err(json!({})).contains("command"));
        assert!(config_err(with(json!({ "command": [] }))).contains("must not be empty"));
        assert!(config_err(with(json!({ "command": [""] }))).contains("command[0]"));
        assert!(
            config_err(with(json!({ "command": ["a"], "bogus": 1 }))).contains("unknown field")
        );
        // An empty argument after the program is legitimate.
        External::new()
            .validate_config(&with(json!({ "command": ["a", ""] })))
            .unwrap();
    }

    #[test]
    fn external_validate_config_rejects_secret_refs() {
        for cfg in [
            with(json!({ "command": ["a", "--token=${secret:T}"] })),
            with(json!({ "params": { "nested": ["${secret:T}"] } })),
            with(json!({ "params": { "${secret:T}": 1 } })),
            with(json!({ "env": ["${secret:T}"] })),
            with(json!({ "secrets": ["${secret:T}"] })),
            with(json!({ "flavor": "${secret:T}" })),
            with(json!({ "watch_files": ["${secret:T}"] })),
            with(json!({ "files": ["${secret:T}"] })),
        ] {
            assert!(config_err(cfg).contains("use `secrets:`"));
        }
    }

    #[test]
    fn external_validate_config_env_and_secret_names() {
        for bad in ["1A", "A-B", "", "A B"] {
            assert!(config_err(with(json!({ "env": [bad] }))).contains("valid variable name"));
            assert!(config_err(with(json!({ "secrets": [bad] }))).contains("valid variable name"));
        }
        for reserved in [
            "PATH",
            "Path",
            "SYSTEMROOT",
            "MALLOPS_PIPELINE_DIR",
            "MALLOPS_X",
        ] {
            assert!(config_err(with(json!({ "env": [reserved] }))).contains("reserved"));
            assert!(config_err(with(json!({ "secrets": [reserved] }))).contains("reserved"));
        }
        assert!(
            config_err(with(json!({ "env": ["TOKEN"], "secrets": ["TOKEN"] })))
                .contains("more than once")
        );
        assert!(config_err(with(json!({ "env": ["A", "A"] }))).contains("more than once"));
    }

    #[test]
    fn external_validate_config_ports_limits_and_params() {
        for bad in ["Train", "1x", "a-b", ""] {
            assert!(config_err(with(json!({ "inputs": { bad: "features" } }))).contains("port"));
            assert!(config_err(with(json!({ "outputs": { bad: "model" } }))).contains("port"));
        }
        assert!(config_err(with(json!({ "outputs": { "m": "nope" } }))).contains("did not match"));
        assert!(config_err(with(json!({ "timeout_secs": 0 }))).contains("timeout_secs"));
        assert!(
            config_err(with(json!({ "request_timeout_secs": 0 }))).contains("request_timeout_secs")
        );
        assert!(config_err(with(json!({ "log_cap_bytes": 0 }))).contains("log_cap_bytes"));
        assert!(config_err(with(json!({ "params": [1] }))).contains("params must be an object"));
    }

    #[test]
    fn external_validate_config_reports_all_errors_with_paths() {
        let errs = config_errs(with(json!({
            "command": [],
            "timeout_secs": 0,
            "request_timeout_secs": 0,
            "target": "",
        })));
        let paths: Vec<_> = errs.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths,
            ["command", "timeout_secs", "request_timeout_secs", "target"]
        );
    }

    #[test]
    fn external_validate_config_requires_ports() {
        let base = json!({ "command": ["a"] });
        let cmd = |extra: serde_json::Value| {
            let mut c = base.clone();
            c.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            c
        };
        assert!(config_err(base.clone()).contains("inputs"));
        assert!(config_err(cmd(json!({ "inputs": {} }))).contains("outputs"));
        assert!(config_err(cmd(json!({ "outputs": { "m": "model" } }))).contains("inputs"));
        assert!(
            config_err(cmd(json!({ "inputs": {}, "outputs": {} }))).contains("at least one port")
        );
        // No inputs is fine.
        External::new()
            .validate_config(&cmd(json!({ "inputs": {}, "outputs": { "m": "metrics" } })))
            .unwrap();
    }

    #[test]
    fn external_validate_config_flavor_needs_model_port() {
        let msg = config_err(with(json!({
            "flavor": "onnx", "inputs": { "d": "dataset" }, "outputs": { "r": "metrics" },
        })));
        assert!(msg.contains("flavor") && msg.contains("model"), "{msg}");
        // A model port on the input side is enough.
        External::new()
            .validate_config(&with(json!({
                "flavor": "onnx", "inputs": { "m": "model" }, "outputs": { "r": "metrics" },
            })))
            .unwrap();
        // The secret check still comes first.
        assert!(
            config_err(with(json!({
                "flavor": "${secret:T}", "inputs": {}, "outputs": { "r": "metrics" },
            })))
            .contains("use `secrets:`")
        );
    }

    #[test]
    fn external_ports_and_cache_flavor_on_model_ports_only() {
        let ports = External::new()
            .resolve_ports(&with(json!({ "flavor": "onnx" })))
            .unwrap();
        assert_eq!(ports.inputs[0].name, "train");
        assert!(ports.inputs[0].required && ports.inputs[0].flavors.is_empty());
        assert_eq!(ports.outputs[0].name, "model");
        assert_eq!(ports.outputs[0].flavors, ["onnx"]);
    }

    #[test]
    fn external_ports_and_cache_override_ports() {
        let cfg = with(json!({
            "flavor": "xgb",
            "inputs": { "data": "dataset", "base": "model" },
            "outputs": {
                "booster": "model",
                "ds": "dataset",
                "feat": "features",
                "raw": { "kind": "dataset", "format": "csv" },
                "report": "metrics",
            },
        }));
        let ports = External::new().resolve_ports(&cfg).unwrap();
        let summary = |ps: &[Port]| {
            ps.iter()
                .map(|p| {
                    (
                        p.name.to_string(),
                        p.kind,
                        p.required,
                        p.formats.clone(),
                        p.flavors.clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let xgb = vec![Cow::Borrowed("xgb")];
        let parquet = vec![Cow::Borrowed("parquet")];
        let csv = vec![Cow::Borrowed("csv")];
        assert_eq!(
            summary(&ports.inputs),
            [
                (
                    "base".into(),
                    ArtifactKind::Model,
                    true,
                    vec![],
                    xgb.clone()
                ),
                ("data".into(), ArtifactKind::Dataset, true, vec![], vec![]),
            ]
        );
        assert_eq!(
            summary(&ports.outputs),
            [
                ("booster".into(), ArtifactKind::Model, true, vec![], xgb),
                (
                    "ds".into(),
                    ArtifactKind::Dataset,
                    true,
                    parquet.clone(),
                    vec![]
                ),
                ("feat".into(), ArtifactKind::Features, true, parquet, vec![]),
                ("raw".into(), ArtifactKind::Dataset, true, csv, vec![]),
                ("report".into(), ArtifactKind::Metrics, true, vec![], vec![]),
            ]
        );
    }

    #[test]
    fn external_resolve_ports_adds_step_with_files_and_no_model() {
        let ports = External::new()
            .resolve_ports(&json!({
                "command": [PYTHON, "./prep.py"],
                "files": ["prep.py"],
                "inputs": { "data": "dataset" },
                "outputs": { "features": "features" },
            }))
            .unwrap();
        let names: Vec<_> = ports.outputs.iter().map(|p| &*p.name).collect();
        assert_eq!(names, ["features", "step"]);
        assert_eq!(ports.outputs[0].formats, ["parquet"]);
        let step = &ports.outputs[1];
        assert_eq!(step.kind, ArtifactKind::Transform);
        assert_eq!(step.formats, ["dir"]);
        assert_eq!(step.flavors, ["mallops-rows"]);

        // With a model output, no `step` output is added.
        let ports = External::new()
            .resolve_ports(&json!({
                "command": [PYTHON, "./train.py"],
                "files": ["train.py"],
                "inputs": { "train": "features" },
                "outputs": { "model": "model" },
            }))
            .unwrap();
        let names: Vec<_> = ports.outputs.iter().map(|p| &*p.name).collect();
        assert_eq!(names, ["model"]);

        // With `files` and `outputs: {}`, only `step` is declared.
        let ports = External::new()
            .resolve_ports(&json!({
                "command": [PYTHON, "./fit.py"],
                "files": ["fit.py"],
                "inputs": { "data": "dataset" },
                "outputs": {},
            }))
            .unwrap();
        let names: Vec<_> = ports.outputs.iter().map(|p| &*p.name).collect();
        assert_eq!(names, ["step"]);
    }

    #[cfg(feature = "schema")]
    #[test]
    fn external_config_schema_has_no_rustdoc_links() {
        let schema = config_schema();
        assert!(!schema.to_string().contains("[`"), "{schema}");
    }

    fn ctx_with(config: serde_json::Value, workdir: &Path) -> Context {
        Context::new(
            RunId::new(),
            workdir.to_path_buf(),
            Arc::new(MemoryStore::new()),
            config,
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        )
    }

    #[test]
    fn external_child_env_omits_pipeline_dir_with_files() {
        let cfg = ExternalConfig::parse(&json!({
            "command": [PYTHON, "./a.py"],
            "files": ["a.py"],
            "inputs": {},
            "outputs": {},
            "env": ["HOME"],
        }))
        .unwrap();
        let lookup = |name: &str| match name {
            "PATH" => Some("/usr/bin".to_owned()),
            "HOME" => Some("/home/u".to_owned()),
            _ => None,
        };
        let env = child_env(&cfg, Path::new("/pipe"), &lookup).unwrap();
        let names: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(names, ["PATH", "HOME"]);
    }

    /// Runs the block with one stored input bound to `port` and a command that cannot spawn.
    async fn run_one_input(port: &str, workdir: &Path) -> Result<BlockOutcome, Error> {
        let store = Arc::new(MemoryStore::new());
        let manifest = Manifest::new(ArtifactKind::Features, "csv");
        let id = store
            .put(manifest.clone(), PayloadSource::Bytes(b"x,y\n"))
            .await
            .unwrap();
        let missing = workdir.join("missing-binary");
        let ctx = Context::new(
            RunId::new(),
            workdir.to_path_buf(),
            store,
            with(json!({ "command": [missing] })),
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let inputs = Inputs::new().with(port, Artifact::new(id, manifest));
        External::new().run(&ctx, inputs).await
    }

    #[tokio::test]
    async fn external_contract_v1_inputs_writable_after_run() {
        // Not unix-only: on Windows read-only inputs would make the cleanup fail.
        let dir = tempfile::tempdir().unwrap();
        let workdir = dir.path().join("w");
        std::fs::create_dir(&workdir).unwrap();
        let err = run_one_input("train", &workdir).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("failed to spawn")),
            "{err:?}"
        );
        assert!(workdir.join("inputs/train").exists());
        std::fs::remove_dir_all(&workdir).unwrap();
    }

    #[tokio::test]
    async fn external_security_rejects_bad_input_port_names() {
        for port in ["../x", "/abs"] {
            let dir = tempfile::tempdir().unwrap();
            let err = run_one_input(port, dir.path()).await.unwrap_err();
            assert!(
                matches!(&err, Error::Runtime(m) if m.contains("invalid input port name")),
                "{port}: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn external_ports_and_cache_uncacheable_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ctx_with(with(json!({})), dir.path());
        assert_eq!(
            External::new().cache_policy(&ctx).await.unwrap(),
            CachePolicy::Uncacheable
        );
    }

    #[tokio::test]
    async fn external_ports_and_cache_watch_files() {
        // Absolute paths: the test must not depend on (or change) the process cwd.
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("train.py");
        let b = dir.path().join("lib.py");
        std::fs::write(&a, "v1").unwrap();
        std::fs::write(&b, "x").unwrap();
        let block = External::new();
        let policy = |files: serde_json::Value| {
            let ctx = ctx_with(with(json!({ "watch_files": files })), dir.path());
            let block = &block;
            async move { block.cache_policy(&ctx).await }
        };
        let first = policy(json!([a, b])).await.unwrap();
        assert!(matches!(
            first,
            CachePolicy::Deterministic {
                extra_hash: Some(_)
            }
        ));
        // Order of watch_files does not matter.
        assert_eq!(policy(json!([b, a])).await.unwrap(), first);
        std::fs::write(&a, "v2").unwrap();
        assert_ne!(policy(json!([a, b])).await.unwrap(), first);
        // Missing file or directory is an error.
        assert!(policy(json!([dir.path().join("missing")])).await.is_err());
        assert!(policy(json!([dir.path()])).await.is_err());
    }

    #[test]
    fn external_argv_resolves_relative_paths() {
        let cfg = ExternalConfig::parse(&with(json!({
            "command": ["./a/b.py", "../x", "python", "data/x", "--out=./m"],
        })))
        .unwrap();
        let base = Path::new("/pipe/line");
        let argv = argv(&cfg, base).unwrap();
        // Native separators only: `/` is not a separator in Windows `\\?\` paths.
        assert_eq!(argv[0], path_string(&base.join("a").join("b.py")).unwrap());
        assert_eq!(argv[1], path_string(&base.join("..").join("x")).unwrap());
        assert_eq!(&argv[2..], ["python", "data/x", "--out=./m"]);
    }

    #[test]
    fn external_child_env_from_lookup() {
        let cfg = ExternalConfig::parse(&with(json!({
            "env": ["HOME", "UNSET"], "secrets": ["TOKEN"],
        })))
        .unwrap();
        let lookup = |name: &str| match name {
            "PATH" => Some("/usr/bin".to_owned()),
            "HOME" => Some("/home/u".to_owned()),
            "TOKEN" | "OTHER" => Some("leak".to_owned()),
            _ => None,
        };
        let env = child_env(&cfg, Path::new("/pipe"), &lookup).unwrap();
        let names: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(names, ["PATH", "HOME", "MALLOPS_PIPELINE_DIR"]);
        assert_eq!(env[0].1, "/usr/bin");
        assert_eq!(env[2].1, "/pipe");
    }

    #[test]
    fn external_stderr_tail_respects_char_boundaries() {
        assert_eq!(tail("abcdef", 3), "def");
        assert_eq!(tail("ab", 10), "ab");
        assert_eq!(tail("aé", 1), "");
    }

    #[cfg(unix)]
    #[test]
    fn external_security_inputs_files_readonly_dirs_writable() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/f"), "x").unwrap();
        set_files_readonly(dir.path(), true).unwrap();
        let ro = |p: &str| {
            std::fs::metadata(dir.path().join(p))
                .unwrap()
                .permissions()
                .readonly()
        };
        assert!(ro("sub/f"));
        assert!(!ro("sub"));
        // Cleanup still works.
        std::fs::remove_dir_all(dir.path().join("sub")).unwrap();
    }

    // -----------------------------------------------------------------------------------------
    // Running `std/external` with `files`, `state/`, `step` and Parquet checks (#288)
    // -----------------------------------------------------------------------------------------

    /// Builds a valid Parquet file with the given Arrow fields and returns its bytes.
    fn parquet_bytes(
        fields: Vec<arrow_schema::Field>,
        arrays: Vec<arrow_array::ArrayRef>,
    ) -> Vec<u8> {
        use std::sync::Arc;
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let batch = arrow_array::RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATA_FILE);
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
        crate::ingest::write_parquet(reader, &path, &path, &CancelSource::new().token()).unwrap();
        std::fs::read(&path).unwrap()
    }

    fn sample_parquet() -> Vec<u8> {
        use arrow_array::{Float64Array, Int64Array, StringArray};
        use arrow_schema::{DataType, Field};
        use std::sync::Arc;
        parquet_bytes(
            vec![
                Field::new("x", DataType::Float64, false),
                Field::new("cat", DataType::Utf8, false),
                Field::new("y", DataType::Int64, false),
            ],
            vec![
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int64Array::from(vec![0, 1])),
            ],
        )
    }

    fn parquet_with_unsupported_type() -> Vec<u8> {
        use arrow_array::{Float64Array, Int32Array};
        use arrow_schema::{DataType, Field};
        use std::sync::Arc;
        parquet_bytes(
            vec![
                Field::new("x", DataType::Float64, false),
                Field::new("small", DataType::Int32, false),
            ],
            vec![
                Arc::new(Float64Array::from(vec![1.0])),
                Arc::new(Int32Array::from(vec![7])),
            ],
        )
    }

    struct ParquetSource(BlockSpec, Vec<u8>);

    impl Block for ParquetSource {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            let bytes = self.1.clone();
            let kind = self.0.outputs[0].kind;
            Box::pin(async move {
                let path = ctx.workdir().join(DATA_FILE);
                std::fs::write(&path, bytes).unwrap();
                let draft = mallops_core::OutputDraft::new(
                    Manifest::new(kind, "parquet"),
                    mallops_core::DraftPayload::File(path),
                );
                Ok(BlockOutcome::Produced(
                    mallops_core::OutputDrafts::new().with("data", draft),
                ))
            })
        }
    }

    /// Runs a pipeline with `src` (Parquet dataset) -> `prep` (`External::with_root(root)`).
    async fn run_files_pipeline(
        store: &Arc<dyn ArtifactStore>,
        root: &Path,
        parquet: Vec<u8>,
        with: serde_json::Value,
        use_cache: bool,
        secrets: MemorySecretProvider,
    ) -> mallops_core::RunSummary {
        use mallops_core::{BlockRegistry, PipelineBuilder, Runtime, RuntimeConfig};
        let mut reg = BlockRegistry::new();
        let src_spec = BlockSpec::new("test/parquet", "1", Stage::Ingest)
            .with_output(Port::new("data", ArtifactKind::Dataset).with_format("parquet"));
        reg.register(Arc::new(ParquetSource(src_spec, parquet)))
            .unwrap();
        reg.register(Arc::new(External::with_root(root.to_path_buf())))
            .unwrap();
        let mut b = PipelineBuilder::new("ext-files");
        b.block("src", "test/parquet".parse().unwrap());
        b.block("prep", "std/external".parse().unwrap())
            .input("data", "src.data")
            .with(with);
        let pipeline = b.build(&reg).unwrap();
        let wd = tempfile::tempdir().unwrap();
        let mut rcfg = RuntimeConfig::new(Arc::clone(store));
        rcfg.workdir_root = wd.path().to_path_buf();
        rcfg.no_cache = !use_cache;
        rcfg.secret_provider = Arc::new(secrets);
        Runtime::new(rcfg).run(&pipeline).await.unwrap()
    }

    /// Python script that copies `inputs/data/data.parquet` to `out/data.parquet` and writes
    /// `outputs.json`. Optional extra body runs before emitting outputs.
    fn py_copy_script(extra: &str) -> String {
        format!(
            r#"import json, os, shutil, pathlib
{extra}
out = pathlib.Path("out")
out.mkdir(exist_ok=True)
shutil.copyfile("inputs/data/data.parquet", out / "data.parquet")
with open("outputs.json", "w") as f:
    json.dump({{
        "protocol_version": 1,
        "status": "produced",
        "outputs": {{
            "out": {{"path": "out", "kind": "dataset", "format": "parquet"}}
        }}
    }}, f)
"#
        )
    }

    #[tokio::test]
    async fn external_files_unlisted_module_import_fails() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("helper.py"), "VAL = 42\n").unwrap();
        std::fs::write(
            root.path().join("prep.py"),
            py_copy_script("import helper\nassert helper.VAL == 42"),
        )
        .unwrap();
        let with = json!({
            "command": [PYTHON, "./prep.py"],
            "files": ["prep.py"],
            "inputs": { "data": "dataset" },
            "outputs": { "out": "dataset" },
        });
        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with,
            true,
            MemorySecretProvider::default(),
        )
        .await;
        let node = &s.nodes["prep"];
        assert_eq!(node.status, mallops_core::Status::Failed);
        let msg = node.error.as_ref().unwrap().to_string();
        assert!(msg.contains("ModuleNotFoundError"), "{msg}");
    }

    #[tokio::test]
    async fn external_files_same_step_id_without_pycache_and_original_bytes_packed() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("helper.py"), "VAL = 42\n").unwrap();
        let original = py_copy_script(
            r##"import helper
assert helper.VAL == 42
assert "MALLOPS_PIPELINE_DIR" not in os.environ
with open("config.json") as cf:
    assert json.load(cf)["phase"] == "build"
# Self-rewrite the working copy; the packed step must keep the original bytes.
with open(__file__, "w") as sf:
    sf.write("# tampered\n")
with open("state/fitted.json", "w") as f:
    json.dump({"v": helper.VAL}, f)
"##,
        );
        std::fs::write(root.path().join("prep.py"), &original).unwrap();
        let with = json!({
            "command": [PYTHON, "./prep.py"],
            "files": ["prep.py", "helper.py"],
            "inputs": { "data": "dataset" },
            "outputs": { "out": "dataset" },
            "target": "y",
        });

        // Two runs with cache disabled -> identical `step` id, no `__pycache__`, original script.
        let s1 = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with.clone(),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        let s2 = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with.clone(),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(s1.nodes["prep"].status, mallops_core::Status::Succeeded);
        assert_eq!(s2.nodes["prep"].status, mallops_core::Status::Succeeded);
        let step1 = s1.nodes["prep"].outputs["step"];
        let step2 = s2.nodes["prep"].outputs["step"];
        assert_eq!(step1, step2, "step id must be deterministic across runs");

        let dest = tempfile::tempdir().unwrap();
        let dir = store.fetch(&step1, &dest.path().join("s")).await.unwrap();
        assert!(!dir.join("files/__pycache__").exists(), "no __pycache__");
        assert_eq!(
            std::fs::read_to_string(dir.join("files/prep.py")).unwrap(),
            original,
            "original bytes read before execution must be packed"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("state/fitted.json")).unwrap(),
            "{\"v\": 42}"
        );
        let step_json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("step.json")).unwrap()).unwrap();
        assert_eq!(step_json["v"], 1);
        assert_eq!(
            step_json["input_columns"]["data"],
            json!([
                {"name": "cat", "type": "string"},
                {"name": "x", "type": "float64"}
            ]),
            "target `y` must be excluded from input_columns"
        );
        assert_eq!(
            step_json["output_columns"],
            json!([
                {"name": "cat", "type": "string"},
                {"name": "x", "type": "float64"}
            ]),
            "target `y` must be excluded from output_columns"
        );

        // With cache enabled: first run populates the cache, second hits it, 1-byte change reruns.
        let s3 = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with.clone(),
            true,
            MemorySecretProvider::default(),
        )
        .await;
        assert!(!s3.nodes["prep"].cached, "first cached run populates cache");
        let s3b = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with.clone(),
            true,
            MemorySecretProvider::default(),
        )
        .await;
        assert!(s3b.nodes["prep"].cached, "unchanged files hit cache");
        std::fs::write(root.path().join("helper.py"), "VAL = 43\n").unwrap();
        std::fs::write(
            root.path().join("prep.py"),
            original.replace("helper.VAL == 42", "helper.VAL == 43"),
        )
        .unwrap();
        let s4 = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with,
            true,
            MemorySecretProvider::default(),
        )
        .await;
        assert!(!s4.nodes["prep"].cached, "changed file must re-execute");
        assert_ne!(s4.nodes["prep"].outputs["step"], step1);
    }

    #[tokio::test]
    async fn external_files_different_state_gives_different_step_id() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        let counter = root.path().join("n.txt");
        std::fs::write(&counter, "0").unwrap();
        std::fs::write(
            root.path().join("prep.py"),
            py_copy_script(&format!(
                r#"p = pathlib.Path({:?})
n = int(p.read_text()) + 1
p.write_text(str(n))
pathlib.Path("state/n.txt").write_text(str(n))
"#,
                counter.to_str().unwrap()
            )),
        )
        .unwrap();
        let with = json!({
            "command": [PYTHON, "./prep.py"],
            "files": ["prep.py"],
            "inputs": { "data": "dataset" },
            "outputs": { "out": "dataset" },
        });
        let s1 = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with.clone(),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        let s2 = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            with,
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_ne!(
            s1.nodes["prep"].outputs["step"],
            s2.nodes["prep"].outputs["step"]
        );
    }

    #[cfg(feature = "package")]
    #[tokio::test]
    async fn external_files_empty_state_packs_and_reloads_via_inference() {
        use mallops_core::{BlockRegistry, PipelineBuilder, Runtime, RuntimeConfig};
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        // Leaves `state/` completely empty.
        std::fs::write(root.path().join("prep.py"), py_copy_script("")).unwrap();

        let mut reg = BlockRegistry::new();
        let src_spec = BlockSpec::new("test/parquet", "1", Stage::Ingest)
            .with_output(Port::new("data", ArtifactKind::Dataset).with_format("parquet"));
        reg.register(Arc::new(ParquetSource(src_spec, sample_parquet())))
            .unwrap();
        reg.register(Arc::new(External::with_root(root.path().to_path_buf())))
            .unwrap();
        reg.register(Arc::new(crate::inference::Inference::new()))
            .unwrap();
        reg.register(Arc::new(crate::inference::ServeBlock::source_http()))
            .unwrap();
        reg.register(Arc::new(crate::inference::ServeBlock::sink_reply()))
            .unwrap();

        let mut b = PipelineBuilder::new("ext-inf");
        b.block("src", "test/parquet".parse().unwrap());
        b.block("prep", "std/external".parse().unwrap())
            .input("data", "src.data")
            .with(json!({
                "command": [PYTHON, "./prep.py"],
                "files": ["prep.py"],
                "inputs": { "data": "dataset" },
                "outputs": { "out": "dataset" },
                "target": "y",
            }));
        b.inference_block("http", "std/source.http".parse().unwrap());
        b.inference("prep").input("data", "http.rows");
        b.inference_block("reply", "std/sink.reply".parse().unwrap())
            .input("data", "prep.rows");

        let pipeline = b.build(&reg).unwrap();
        let wd = tempfile::tempdir().unwrap();
        let mut rcfg = RuntimeConfig::new(Arc::clone(&store));
        rcfg.workdir_root = wd.path().to_path_buf();
        let summary = Runtime::new(rcfg).run(&pipeline).await.unwrap();
        assert_eq!(
            summary.nodes["inference"].status,
            mallops_core::Status::Succeeded,
            "{:?}",
            summary.nodes["inference"].error
        );
        let pkg_id = summary.nodes["inference"].outputs["package"];
        let dest = tempfile::tempdir().unwrap();
        let loaded = crate::InferencePackage::load(&*store, &pkg_id, &dest.path().join("p"))
            .await
            .unwrap();
        assert_eq!(
            loaded.io_schema(),
            &json!({
                "input": [
                    {"name": "cat", "type": "string"},
                    {"name": "x", "type": "float64"},
                ],
                "output": [
                    {"name": "cat", "type": "string"},
                    {"name": "x", "type": "float64"},
                ],
            })
        );

        // Changing `state/` produces a different package id.
        std::fs::write(
            root.path().join("prep.py"),
            py_copy_script("pathlib.Path('state/learned.txt').write_text('v1')"),
        )
        .unwrap();
        let wd2 = tempfile::tempdir().unwrap();
        let mut rcfg2 = RuntimeConfig::new(Arc::clone(&store));
        rcfg2.workdir_root = wd2.path().to_path_buf();
        let summary2 = Runtime::new(rcfg2).run(&pipeline).await.unwrap();
        assert_eq!(
            summary2.nodes["inference"].status,
            mallops_core::Status::Succeeded
        );
        let pkg_id2 = summary2.nodes["inference"].outputs["package"];
        assert_ne!(
            pkg_id, pkg_id2,
            "different state/ must give a new package id"
        );
        let dest2 = tempfile::tempdir().unwrap();
        crate::InferencePackage::load(&*store, &pkg_id2, &dest2.path().join("p"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn external_files_secret_never_leaks_into_error_config_or_step() {
        const SECRET: &str = "top-secret-999";
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();

        // Failing script prints secret on stdout AND stderr.
        std::fs::write(
            root.path().join("fail.py"),
            r#"import os, sys
s = os.environ["API_SECRET"]
print("stdout=" + s)
print("stderr=" + s, file=sys.stderr)
sys.exit(2)
"#,
        )
        .unwrap();
        let fail_with = json!({
            "command": [PYTHON, "./fail.py"],
            "files": ["fail.py"],
            "secrets": ["API_SECRET"],
            "inputs": { "data": "dataset" },
            "outputs": {},
        });
        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            fail_with,
            false,
            MemorySecretProvider::default().with_secret("API_SECRET", SECRET),
        )
        .await;
        let msg = s.nodes["prep"].error.as_ref().unwrap().to_string();
        assert!(!msg.contains(SECRET), "secret leaked in error");
        assert!(msg.contains("stderr=***"), "{msg}");

        // Succeeding script: neither `config.json` nor `step.json` contains the secret.
        std::fs::write(
            root.path().join("ok.py"),
            py_copy_script(&format!(
                "assert {SECRET:?} not in pathlib.Path('config.json').read_text()"
            )),
        )
        .unwrap();
        let ok_with = json!({
            "command": [PYTHON, "./ok.py"],
            "files": ["ok.py"],
            "secrets": ["API_SECRET"],
            "inputs": { "data": "dataset" },
            "outputs": { "out": "dataset" },
        });
        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            ok_with,
            false,
            MemorySecretProvider::default().with_secret("API_SECRET", SECRET),
        )
        .await;
        assert_eq!(s.nodes["prep"].status, mallops_core::Status::Succeeded);
        let dest = tempfile::tempdir().unwrap();
        let dir = store
            .fetch(&s.nodes["prep"].outputs["step"], &dest.path().join("s"))
            .await
            .unwrap();
        let step_text = std::fs::read_to_string(dir.join("step.json")).unwrap();
        assert!(!step_text.contains(SECRET), "secret leaked in step.json");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn external_files_rejects_symlinks_in_files_and_state() {
        use std::os::unix::fs::symlink;
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("real.py"), py_copy_script("")).unwrap();
        symlink("real.py", root.path().join("link.py")).unwrap();

        // Symlink in `with.files` -> Error::Validation with path `files[0]`.
        let block = External::with_root(root.path().to_path_buf());
        let wd = tempfile::tempdir().unwrap();
        let ctx = ctx_with(
            json!({
                "command": [PYTHON, "./link.py"],
                "files": ["link.py"],
                "inputs": {},
                "outputs": {},
            }),
            wd.path(),
        );
        for err in [
            block.cache_policy(&ctx).await.unwrap_err(),
            block.run(&ctx, Inputs::new()).await.unwrap_err(),
        ] {
            match err {
                Error::Validation(errs) => assert_eq!(errs[0].path, "files[0]"),
                other => panic!("expected Error::Validation, got {other:?}"),
            }
        }

        // Symlink created inside `state/` -> Error::Runtime.
        std::fs::write(
            root.path().join("bad_state.py"),
            py_copy_script(
                "pathlib.Path('t.txt').write_text('x')\nos.symlink('../t.txt', 'state/link')",
            ),
        )
        .unwrap();
        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            json!({
                "command": [PYTHON, "./bad_state.py"],
                "files": ["bad_state.py"],
                "inputs": { "data": "dataset" },
                "outputs": { "out": "dataset" },
            }),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(s.nodes["prep"].status, mallops_core::Status::Failed);
        assert!(
            s.nodes["prep"]
                .error
                .as_ref()
                .unwrap()
                .to_string()
                .contains("symlink")
        );

        // Replacing `state/` itself with a symlink -> Error::Runtime.
        std::fs::write(
            root.path().join("swap_state.py"),
            py_copy_script(
                "os.rmdir('state')\npathlib.Path('alt').mkdir()\nos.symlink('alt', 'state')",
            ),
        )
        .unwrap();
        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            json!({
                "command": [PYTHON, "./swap_state.py"],
                "files": ["swap_state.py"],
                "inputs": { "data": "dataset" },
                "outputs": { "out": "dataset" },
            }),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(s.nodes["prep"].status, mallops_core::Status::Failed);
        assert!(
            s.nodes["prep"]
                .error
                .as_ref()
                .unwrap()
                .to_string()
                .contains("directory")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn external_files_without_exec_bit_runs_as_dot_slash() {
        use std::os::unix::fs::PermissionsExt;
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("run.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nprintf '{\"protocol_version\":1,\"status\":\"produced\",\"outputs\":{}}' > outputs.json\n",
        )
        .unwrap();
        // Explicitly clear executable bits.
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o644)).unwrap();

        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            json!({
                "command": ["./run.sh"],
                "files": ["run.sh"],
                "inputs": { "data": "dataset" },
                "outputs": {},
            }),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(
            s.nodes["prep"].status,
            mallops_core::Status::Succeeded,
            "{:?}",
            s.nodes["prep"].error
        );
    }

    #[tokio::test]
    async fn external_files_rejects_step_in_outputs_json_and_checks_columns_and_types() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();

        // 1. Script writing `step` in outputs.json is refused.
        std::fs::write(
            root.path().join("smuggle.py"),
            r#"import json, pathlib
pathlib.Path("fake").mkdir()
pathlib.Path("fake/step.json").write_text("{}")
with open("outputs.json", "w") as f:
    json.dump({"protocol_version": 1, "status": "produced", "outputs": {
        "step": {"path": "fake", "kind": "transform", "format": "dir"}
    }}, f)
"#,
        )
        .unwrap();
        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            json!({
                "command": [PYTHON, "./smuggle.py"],
                "files": ["smuggle.py"],
                "inputs": { "data": "dataset" },
                "outputs": {},
            }),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(s.nodes["prep"].status, mallops_core::Status::Failed);
        assert!(
            s.nodes["prep"]
                .error
                .as_ref()
                .unwrap()
                .to_string()
                .contains("`step` is reserved")
        );

        // 2. `with.columns` checked against real Parquet schema (list with 1 input, and map).
        std::fs::write(root.path().join("ok.py"), py_copy_script("")).unwrap();
        for cols in [json!(["missing"]), json!({"data": ["x", "missing"]})] {
            let s = run_files_pipeline(
                &store,
                root.path(),
                sample_parquet(),
                json!({
                    "command": [PYTHON, "./ok.py"],
                    "files": ["ok.py"],
                    "inputs": { "data": "dataset" },
                    "outputs": { "out": "dataset" },
                    "columns": cols,
                }),
                false,
                MemorySecretProvider::default(),
            )
            .await;
            assert_eq!(s.nodes["prep"].status, mallops_core::Status::Failed);
            let msg = s.nodes["prep"].error.as_ref().unwrap().to_string();
            assert!(msg.contains("missing") && msg.contains("data"), "{msg}");
        }

        // 3. Unsupported Arrow type (`Int32`): `with.columns` accepts it (checked against real
        // schema), `input_columns` omits it, and `output_columns` becomes `null`.
        let s = run_files_pipeline(
            &store,
            root.path(),
            parquet_with_unsupported_type(),
            json!({
                "command": [PYTHON, "./ok.py"],
                "files": ["ok.py"],
                "inputs": { "data": "dataset" },
                "outputs": { "out": "dataset" },
                "columns": ["x", "small"],
            }),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(
            s.nodes["prep"].status,
            mallops_core::Status::Succeeded,
            "{:?}",
            s.nodes["prep"].error
        );
        let dest = tempfile::tempdir().unwrap();
        let dir = store
            .fetch(&s.nodes["prep"].outputs["step"], &dest.path().join("s"))
            .await
            .unwrap();
        let step_json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("step.json")).unwrap()).unwrap();
        assert_eq!(
            step_json["input_columns"]["data"],
            json!([{"name": "x", "type": "float64"}])
        );
        assert_eq!(step_json["output_columns"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn external_without_files_accepts_parquet_input_without_data_parquet() {
        let store = Arc::new(MemoryStore::new());
        let manifest = Manifest::new(ArtifactKind::Dataset, "parquet");
        let pq = sample_parquet();
        let id = store
            .put(
                manifest.clone(),
                PayloadSource::Files(BTreeMap::from([
                    (
                        mallops_core::RelPath::parse("part-0.parquet").unwrap(),
                        pq.as_slice(),
                    ),
                    (
                        mallops_core::RelPath::parse("part-1.parquet").unwrap(),
                        pq.as_slice(),
                    ),
                ])),
            )
            .await
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("ok.py");
        std::fs::write(
            &script,
            r#"import json, pathlib
assert (pathlib.Path("inputs/data") / "part-0.parquet").is_file()
assert (pathlib.Path("inputs/data") / "part-1.parquet").is_file()
pathlib.Path("out.json").write_text("{}")
with open("outputs.json", "w") as f:
    json.dump({
        "protocol_version": 1,
        "status": "produced",
        "outputs": {"m": {"path": "out.json", "kind": "metrics", "format": "json"}},
    }, f)
"#,
        )
        .unwrap();

        let wd = tempfile::tempdir().unwrap();
        let ctx = Context::new(
            RunId::new(),
            wd.path().to_path_buf(),
            store,
            json!({
                "command": [PYTHON, script],
                "inputs": { "data": "dataset" },
                "outputs": { "m": "metrics" },
            }),
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let inputs = Inputs::new().with("data", Artifact::new(id, manifest));
        let out = External::new().run(&ctx, inputs).await.unwrap();
        assert!(matches!(out, BlockOutcome::Produced(_)));
    }

    #[tokio::test]
    async fn external_target_typo_not_in_any_schema_fails() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("ok.py"), py_copy_script("")).unwrap();

        let s = run_files_pipeline(
            &store,
            root.path(),
            sample_parquet(),
            json!({
                "command": [PYTHON, "./ok.py"],
                "files": ["ok.py"],
                "inputs": { "data": "dataset" },
                "outputs": { "out": "dataset" },
                "target": "typo_col",
            }),
            false,
            MemorySecretProvider::default(),
        )
        .await;
        assert_eq!(s.nodes["prep"].status, mallops_core::Status::Failed);
        assert_eq!(
            s.nodes["prep"].error.as_ref().unwrap().to_string(),
            "runtime error: with.target: column `typo_col` is in no input nor output"
        );
    }

    #[tokio::test]
    async fn external_target_is_not_checked_if_a_schema_is_unknown() {
        let store = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("ok.py"), py_copy_script("")).unwrap();
        let mut inputs = Inputs::new();
        for (port, format, file, bytes) in [
            ("data", "parquet", DATA_FILE, sample_parquet()),
            ("lab", "csv", "lab.csv", b"id,wear\n1,2\n".to_vec()),
        ] {
            let manifest = Manifest::new(ArtifactKind::Dataset, format);
            let files = BTreeMap::from([(
                mallops_core::RelPath::parse(file).unwrap(),
                bytes.as_slice(),
            )]);
            let id = store
                .put(manifest.clone(), PayloadSource::Files(files))
                .await
                .unwrap();
            inputs = inputs.with(port, Artifact::new(id, manifest));
        }
        let wd = tempfile::tempdir().unwrap();
        let ctx = Context::new(
            RunId::new(),
            wd.path().to_path_buf(),
            store,
            json!({
                "command": [PYTHON, "./ok.py"],
                "files": ["ok.py"],
                "inputs": { "data": "dataset", "lab": "dataset" },
                "outputs": { "out": "dataset" },
                // Only in the CSV, which mallops does not read.
                "target": "wear",
            }),
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let block = External::with_root(root.path().to_path_buf());
        let out = block.run(&ctx, inputs).await.unwrap();
        assert!(matches!(out, BlockOutcome::Produced(_)));
    }

    #[tokio::test]
    async fn external_files_rejects_outputs_in_state() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        for path in ["state/stats.json", "./state/stats.json", "state"] {
            std::fs::write(
                root.path().join("stats.py"),
                format!(
                    r#"import json
open("state/stats.json", "w").write("{{}}")
json.dump({{"protocol_version": 1, "status": "produced", "outputs": {{
    "stats": {{"path": "{path}", "kind": "metrics", "format": "json"}}
}}}}, open("outputs.json", "w"))
"#
                ),
            )
            .unwrap();
            let s = run_files_pipeline(
                &store,
                root.path(),
                sample_parquet(),
                json!({
                    "command": [PYTHON, "./stats.py"],
                    "files": ["stats.py"],
                    "inputs": { "data": "dataset" },
                    "outputs": { "stats": "metrics" },
                }),
                false,
                MemorySecretProvider::default(),
            )
            .await;
            let msg = s.nodes["prep"].error.as_ref().unwrap().to_string();
            assert!(
                msg.contains("output `stats`") && msg.contains("must not be in `state/`"),
                "{path}: {msg}"
            );
        }
    }
}
