//! `std/external`: runs any external command as a block with user-declared ports through the
//! versioned file contract v1 (see `contract`), without Rust bindings (ADR-0003).

pub(crate) mod config;
#[cfg(feature = "external")]
pub(crate) mod contract;
#[cfg(feature = "external")]
pub(crate) mod process;

#[cfg(feature = "external")]
pub(crate) use block::External;

#[cfg(feature = "external")]
mod block {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Component, Path, PathBuf};
    use std::time::Duration;

    use mallops_core::{
        ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context, Digest,
        Error, Inputs, Port, ResolvedPorts, Stage,
    };

    use super::config::ExternalConfig;
    use super::contract::{
        self, CONFIG_FILE, ConfigFile, INPUTS_FILE, InputEntry, InputsFile, PROTOCOL_VERSION,
    };
    use super::process::{ChildSpec, run_child};
    use crate::is_port_name;

    /// Default `log_cap_bytes` (per stream).
    pub(crate) const DEFAULT_LOG_CAP: usize = 1024 * 1024;

    /// Flavor of the automatic `step` output of `std/external` with `files` (ADR-0024 D2).
    const ROWS_FLAVOR: &str = "mallops-rows";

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
    fn argv(cfg: &ExternalConfig, pipeline_dir: &Path) -> Result<Vec<String>, Error> {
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

    /// The child's environment without secrets (D13-4): `PATH` (+ `SYSTEMROOT` on Windows) and
    /// `MALLOPS_PIPELINE_DIR`, then each `env` name found by `lookup` (unset names are skipped).
    fn child_env(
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
        env.push(("MALLOPS_PIPELINE_DIR".into(), path_string(pipeline_dir)?));
        Ok(env)
    }

    fn path_string(path: &Path) -> Result<String, Error> {
        path.to_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::Runtime(format!("path is not UTF-8: {}", path.display())))
    }

    fn io_err(path: &Path) -> impl Fn(std::io::Error) -> Error + '_ {
        move |e| Error::Runtime(format!("{}: {e}", path.display()))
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
    fn set_files_readonly(dir: &Path, readonly: bool) -> Result<(), Error> {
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
    struct WritableOnDrop(PathBuf);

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
        let inputs_kind =
            &mut schema["properties"]["inputs"]["additionalProperties"]["description"];
        assert!(
            inputs_kind.is_string(),
            "no `inputs` kind in the external schema"
        );
        *inputs_kind = "Artifact kind of the port.".into();

        let outputs_variants =
            &mut schema["properties"]["outputs"]["additionalProperties"]["anyOf"];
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
    pub(crate) struct External(BlockSpec);

    impl External {
        pub(crate) fn new() -> Self {
            // No static ports: they come from `with.inputs` / `with.outputs`.
            let spec = BlockSpec::new("std/external", "0.1.0", Stage::Custom);
            #[cfg(feature = "schema")]
            let spec = spec.with_config_schema(config_schema());
            Self(spec)
        }
    }

    impl Block for External {
        fn spec(&self) -> &BlockSpec {
            &self.0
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

        fn cache_policy<'a>(
            &'a self,
            ctx: &'a Context,
        ) -> BoxFuture<'a, Result<CachePolicy, Error>> {
            Box::pin(async move {
                let cfg = ExternalConfig::parse(ctx.config()).map_err(Error::Validation)?;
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
                if !cfg.files.is_empty() {
                    return Err(Error::Runtime(
                        "`std/external` with `files` cannot run yet".into(),
                    ));
                }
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
                let cwd = std::env::current_dir()
                    .map_err(|e| Error::Runtime(format!("cannot resolve the pipeline dir: {e}")))?;

                let inputs_dir = workdir.join("inputs");
                std::fs::create_dir_all(&inputs_dir).map_err(io_err(&inputs_dir))?;
                let _writable = WritableOnDrop(inputs_dir.clone());
                let mut entries = BTreeMap::new();
                for (port, artifact) in inputs.iter() {
                    // Library callers bypass the pipeline validation: never join an unchecked name.
                    if !is_port_name(port) {
                        return Err(Error::Runtime(format!("invalid input port name `{port}`")));
                    }
                    let rel = format!("inputs/{port}");
                    let dest = inputs_dir.join(port);
                    ctx.store().fetch(&artifact.id(), &dest).await?;
                    set_files_readonly(&dest, true)?;
                    entries.insert(
                        port.to_owned(),
                        InputEntry {
                            id: artifact.id().to_hex(),
                            path: rel,
                            manifest: artifact.manifest().clone(),
                        },
                    );
                }
                let inputs_file = InputsFile {
                    protocol_version: PROTOCOL_VERSION,
                    inputs: entries,
                };
                let config_file = ConfigFile {
                    protocol_version: PROTOCOL_VERSION,
                    flavor: cfg.flavor.clone(),
                    params: cfg.params.clone().unwrap_or_else(|| serde_json::json!({})),
                    run_id: ctx.run_id().to_string(),
                };
                write_json(&workdir.join(INPUTS_FILE), &inputs_file)?;
                write_json(&workdir.join(CONFIG_FILE), &config_file)?;

                let secret_env = cfg
                    .secrets
                    .iter()
                    .map(|name| Ok((name.clone(), ctx.secret(name)?)))
                    .collect::<Result<Vec<_>, Error>>()?;
                let spec = ChildSpec {
                    argv: argv(&cfg, &cwd)?,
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
                contract::read_outputs(workdir)?.into_outcome(workdir, cfg.flavor.as_deref())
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
            assert_eq!(spec.version, "0.1.0");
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
                assert!(
                    config_err(with(json!({ "secrets": [bad] }))).contains("valid variable name")
                );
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
                assert!(
                    config_err(with(json!({ "inputs": { bad: "features" } }))).contains("port")
                );
                assert!(config_err(with(json!({ "outputs": { bad: "model" } }))).contains("port"));
            }
            assert!(
                config_err(with(json!({ "outputs": { "m": "nope" } }))).contains("did not match")
            );
            assert!(config_err(with(json!({ "timeout_secs": 0 }))).contains("timeout_secs"));
            assert!(
                config_err(with(json!({ "request_timeout_secs": 0 })))
                    .contains("request_timeout_secs")
            );
            assert!(config_err(with(json!({ "log_cap_bytes": 0 }))).contains("log_cap_bytes"));
            assert!(
                config_err(with(json!({ "params": [1] }))).contains("params must be an object")
            );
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
                config_err(cmd(json!({ "inputs": {}, "outputs": {} })))
                    .contains("at least one port")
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
                    "command": ["python3", "./prep.py"],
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
                    "command": ["python3", "./train.py"],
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
                    "command": ["python3", "./fit.py"],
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

        #[tokio::test]
        async fn external_run_with_files_returns_clear_error() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = ctx_with(
                json!({
                    "command": ["python3", "./prep.py"],
                    "files": ["prep.py"],
                    "inputs": {},
                    "outputs": {},
                }),
                dir.path(),
            );
            let err = External::new().run(&ctx, Inputs::new()).await.unwrap_err();
            assert!(
                matches!(&err, Error::Runtime(m) if m.contains("`files`")),
                "{err:?}"
            );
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
    }
}
