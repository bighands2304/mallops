//! `std/external` script node in an inference graph (ADR-0024 D4, D9, D10, D14).
//!
//! Runs a long-lived [`RowsWorker`] inside a per-node workdir created under the package's
//! temporary directory (never inside the verified package copy): executable `files/`, read-only
//! files under `state/` (created empty if missing), and `config.json` with `phase: "inference"`,
//! `run_id: null` and `input_columns`.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use mallops_core::{CancelToken, Error, SecretProvider};
use serde_json::{Map, Value, json};

use super::columns::needs;
use super::exec::{NodeError, Row, Rows, blocking};
use super::{Column, FILES, Node, Step};
use crate::external::config::{ExternalConfig, script_path};
use crate::external::contract::{CONFIG_FILE, ConfigFile, PROTOCOL_VERSION};
use crate::external::files::read_files;
use crate::external::step::{FILES_DIR, STATE_DIR, write_files};
use crate::external::{WritableOnDrop, argv, child_env, set_files_readonly};
use crate::rows_worker::{CallError, RowsWorker, WorkerSpec};

fn io_err(path: &Path) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| Error::Runtime(format!("{}: {e}", path.display()))
}

/// Replaces `${env:NAME}` in `s` in a single pass, without re-scanning replaced text.
fn resolve_env_str(s: &str, lookup: &dyn Fn(&str) -> Option<String>) -> Result<String, Error> {
    const PREFIX: &str = "${env:";
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(pos) = rest.find(PREFIX) {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + PREFIX.len()..];
        let Some(end) = after.find('}') else {
            return Err(Error::Config(
                "unterminated `${env:...}` reference in `command`".into(),
            ));
        };
        let name = &after[..end];
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(Error::Config(format!(
                "invalid environment variable name `{name}` in `command`"
            )));
        }
        if name.to_ascii_uppercase().starts_with("MALLOPS_SECRET_") {
            return Err(Error::Config(format!(
                "`${{env:{name}}}` is a secret: name it in `secrets`"
            )));
        }
        let value = lookup(name)
            .ok_or_else(|| Error::Config(format!("missing environment variable `{name}`")))?;
        out.push_str(&value);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Resolves `${env:...}` in `with.command` (single pass) and re-validates the resolved `with`
/// against `files`.
fn resolve_inference_config(
    with: &Value,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<ExternalConfig, Error> {
    let mut resolved = with.clone();
    if let Some(args) = resolved.get_mut("command").and_then(Value::as_array_mut) {
        for arg in args {
            if let Value::String(s) = arg {
                *s = resolve_env_str(s, lookup)?;
            }
        }
    }
    let cfg = ExternalConfig::parse_inference(&resolved).map_err(|errs| {
        let msgs: Vec<_> = errs.iter().map(ToString::to_string).collect();
        Error::Config(msgs.join("; "))
    })?;
    // Even if a resolved env value contained literal `${env:...}`, `./` arguments must be in `files`.
    let files: BTreeSet<_> = cfg
        .files
        .iter()
        .map(|f| script_path(f))
        .collect::<Result<_, _>>()?;
    for (i, arg) in cfg.command.iter().enumerate() {
        if arg.starts_with("./") && !script_path(arg).is_ok_and(|p| files.contains(&p)) {
            return Err(Error::Config(format!(
                "command[{i}]: `{arg}` is not in `files`"
            )));
        }
    }
    Ok(cfg)
}

/// Guards the staged workdir in the required drop order: clear read-only bits on `state/` first,
/// then release the package temporary directory.
struct WorkdirGuard {
    _writable: WritableOnDrop,
    _dir: Arc<dyn Any + Send + Sync>,
}

struct StagedWorkdir {
    workdir: PathBuf,
    argv: Vec<String>,
    guard: WorkdirGuard,
}

/// A validated script node whose environment and secrets are resolved, ready to materialize its
/// workdir and spawn its worker process.
pub(super) struct PreparedScript {
    cfg: ExternalConfig,
    payload_dir: PathBuf,
    shared: bool,
    input_columns: BTreeMap<String, Vec<Column>>,
    required: BTreeMap<String, Vec<String>>,
    env: Vec<(String, String)>,
    secret_values: Vec<String>,
}

impl PreparedScript {
    /// Checks configuration, resolves `${env:...}` in `command` (inference-only), resolves all
    /// `env` names and `secrets`, and gathers the required columns per connected input port.
    /// Creates no directory and starts no process.
    pub(super) fn prepare(
        node: &Node,
        step: Option<&Step>,
        payload_dir: PathBuf,
        secrets: &dyn SecretProvider,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, Error> {
        let (cfg, shared, input_columns) = match (step, &node.with) {
            (
                Some(Step::Rows {
                    config,
                    input_columns,
                    ..
                }),
                _,
            ) => ((**config).clone(), true, input_columns.clone()),
            (None, Some(with)) => (
                resolve_inference_config(with, lookup)?,
                false,
                BTreeMap::new(),
            ),
            _ => {
                return Err(Error::Runtime("missing script configuration".into()));
            }
        };

        for name in &cfg.env {
            if lookup(name).is_none() {
                return Err(Error::Config(format!(
                    "missing environment variable `{name}`"
                )));
            }
        }
        let mut env = child_env(&cfg, Path::new(""), lookup)?;
        let mut secret_values = Vec::with_capacity(cfg.secrets.len());
        for name in &cfg.secrets {
            let secret = secrets.get(name)?;
            let value = secret.expose().to_owned();
            env.push((name.clone(), value.clone()));
            secret_values.push(value);
        }

        let mut required = BTreeMap::new();
        for port in node.r#in.keys() {
            if let Some(cols) = needs(Some(&cfg), step, port)
                && !cols.is_empty()
            {
                required.insert(
                    port.clone(),
                    cols.into_iter().map(|(name, _)| name).collect(),
                );
            }
        }

        Ok(Self {
            cfg,
            payload_dir,
            shared,
            input_columns,
            required,
            env,
            secret_values,
        })
    }

    /// Materializes `files/`, `state/` and `config.json` under `workdir` off the async runtime
    /// and starts the worker. If this future is dropped at any point, read-only bits on `state/`
    /// are still cleared before `dir` drops.
    pub(super) async fn start(
        self,
        workdir: PathBuf,
        dir: Arc<dyn Any + Send + Sync>,
    ) -> Result<Script, Error> {
        let Self {
            cfg,
            payload_dir,
            shared,
            input_columns,
            required,
            env,
            secret_values,
        } = self;
        let timeout = Duration::from_secs(cfg.request_timeout_secs);
        let target = cfg.target.clone();

        let staged = tokio::task::spawn_blocking(move || {
            // `dir` is captured before `writable` is created, so if staging returns an error
            // `writable` drops first and clears read-only bits before `dir` removes the tempdir.
            let workdir = std::path::absolute(&workdir).map_err(io_err(&workdir))?;
            std::fs::create_dir_all(&workdir).map_err(io_err(&workdir))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&workdir, std::fs::Permissions::from_mode(0o700))
                    .map_err(io_err(&workdir))?;
            }

            let files = read_files(&payload_dir.join(FILES), &cfg.files, "")?;
            let files_dir = workdir.join(FILES_DIR);
            write_files(&files_dir, &files, true)?;

            let state_dir = workdir.join(STATE_DIR);
            std::fs::create_dir_all(&state_dir).map_err(io_err(&state_dir))?;
            let writable = WritableOnDrop(state_dir.clone());
            if shared {
                copy_state_if_present(&payload_dir.join(STATE_DIR), &state_dir)?;
            }
            set_files_readonly(&state_dir, true)?;

            let input_columns = serde_json::to_value(&input_columns)
                .map_err(|e| Error::Runtime(format!("{CONFIG_FILE}: {e}")))?;
            let config_file = ConfigFile {
                protocol_version: PROTOCOL_VERSION,
                phase: "inference",
                flavor: cfg.flavor.clone(),
                params: cfg.params.clone().unwrap_or_else(|| json!({})),
                run_id: None,
                input_columns: Some(input_columns),
            };
            let config_path = workdir.join(CONFIG_FILE);
            let bytes = serde_json::to_vec_pretty(&config_file)
                .map_err(|e| Error::Runtime(format!("{}: {e}", config_path.display())))?;
            std::fs::write(&config_path, bytes).map_err(io_err(&config_path))?;

            let argv = argv(&cfg, &files_dir)?;
            Ok::<_, Error>(StagedWorkdir {
                workdir,
                argv,
                guard: WorkdirGuard {
                    _writable: writable,
                    _dir: dir,
                },
            })
        })
        .await
        .map_err(|e| Error::Runtime(format!("staging task: {e}")))??;

        let StagedWorkdir {
            workdir,
            argv,
            guard,
        } = staged;
        let spec = WorkerSpec {
            argv,
            cwd: workdir,
            env,
            timeout,
            secrets: secret_values,
        };
        let worker = RowsWorker::start(spec).await?;
        Ok(Script {
            worker,
            _guard: guard,
            input_spec: Arc::new(InputSpec { required, target }),
        })
    }
}

/// Copies `src` into `dst` when `src` exists; refuses symlinks and special files.
fn copy_state_if_present(src: &Path, dst: &Path) -> Result<(), Error> {
    let meta = match std::fs::symlink_metadata(src) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io_err(src)(e)),
    };
    if !meta.is_dir() {
        return Err(Error::Runtime(format!(
            "`{STATE_DIR}` in package must be a directory"
        )));
    }
    copy_tree(src, dst)
}

fn copy_tree(src: &Path, dst: &Path) -> Result<(), Error> {
    for entry in std::fs::read_dir(src).map_err(io_err(src))? {
        let entry = entry.map_err(io_err(src))?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        let meta = std::fs::symlink_metadata(&from).map_err(io_err(&from))?;
        if meta.file_type().is_symlink() {
            return Err(Error::Runtime(format!(
                "{}: symlinks are not allowed in `{STATE_DIR}/`",
                from.display()
            )));
        }
        if meta.is_dir() {
            std::fs::create_dir_all(&to).map_err(io_err(&to))?;
            copy_tree(&from, &to)?;
        } else if meta.is_file() {
            let bytes = std::fs::read(&from).map_err(io_err(&from))?;
            std::fs::write(&to, bytes).map_err(io_err(&to))?;
        } else {
            return Err(Error::Runtime(format!(
                "{}: special files are not allowed in `{STATE_DIR}/`",
                from.display()
            )));
        }
    }
    Ok(())
}

/// Column requirements and target column shared with the blocking input-shaping task.
struct InputSpec {
    required: BTreeMap<String, Vec<String>>,
    target: Option<String>,
}

impl InputSpec {
    fn build_inputs(&self, inputs: &[(String, Rows)], n: usize) -> Result<Vec<Value>, NodeError> {
        let mut batch = Vec::with_capacity(n);
        for i in 0..n {
            for (port, rows) in inputs {
                let row = &rows[i];
                if let Some(cols) = self.required.get(port.as_str()) {
                    for col in cols {
                        if !row.contains_key(col) {
                            return Err(NodeError::Refused {
                                index: Some(i),
                                why: format!("missing column '{col}'"),
                            });
                        }
                    }
                }
            }
            let item = if inputs.len() == 1
                && let Some((_, rows)) = inputs.first()
            {
                Value::Object(strip_target(&rows[i], self.target.as_deref()))
            } else {
                let mut obj = Map::with_capacity(inputs.len());
                for (port, rows) in inputs {
                    obj.insert(
                        port.clone(),
                        Value::Object(strip_target(&rows[i], self.target.as_deref())),
                    );
                }
                Value::Object(obj)
            };
            batch.push(item);
        }
        Ok(batch)
    }
}

/// A running `std/external` inference node.
pub(super) struct Script {
    // Drop order: kill the child process first, then clear read-only bits on `state/` and release
    // the package temporary directory via `_guard`.
    worker: RowsWorker,
    _guard: WorkdirGuard,
    input_spec: Arc<InputSpec>,
}

impl Script {
    /// Checks required columns, strips `target`, shapes rows for single or multiple connected
    /// inputs off the async runtime, and calls the worker process.
    pub(super) async fn run(
        &self,
        inputs: &BTreeMap<&str, Rows>,
        n: usize,
        cancel: &CancelToken,
    ) -> Result<Vec<Value>, NodeError> {
        let spec = Arc::clone(&self.input_spec);
        let owned: Vec<(String, Rows)> = inputs
            .iter()
            .map(|(&port, rows)| (port.to_owned(), Arc::clone(rows)))
            .collect();
        let batch = blocking(move || spec.build_inputs(&owned, n)).await?;
        match self
            .worker
            .call(true, Value::Array(batch), Some(cancel))
            .await
        {
            Ok(Value::Array(out)) => Ok(out),
            Ok(_) => Err(NodeError::Failed(
                "invalid worker reply to `predict_batch`".into(),
            )),
            Err(CallError::Rejected { index, message }) => Err(NodeError::Refused {
                index: Some(index),
                why: message,
            }),
            Err(CallError::Worker(message)) => Err(NodeError::ScriptError(message)),
            Err(CallError::Failed(e)) => Err(NodeError::Failed(e.to_string())),
        }
    }
}

fn strip_target(row: &Row, target: Option<&str>) -> Row {
    let mut row = row.clone();
    if let Some(t) = target {
        row.remove(t);
    }
    row
}

#[cfg(test)]
mod tests {
    use mallops_core::MemorySecretProvider;

    use super::*;

    fn lookup_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name: &str| map.get(name).cloned()
    }

    #[test]
    fn resolve_env_is_single_pass_and_rechecks_files() {
        let base = |cmd: Value| {
            json!({
                "command": cmd,
                "files": ["ok.py"],
                "inputs": {"data": "dataset"},
                "outputs": {},
            })
        };
        // Single pass: replaced text containing `${env:B}` is NOT expanded again.
        let env = lookup_from(&[("A", "${env:B}"), ("B", "expanded"), ("S", "ok.py")]);
        let cfg =
            resolve_inference_config(&base(json!(["python3", "./${env:S}", "${env:A}"])), &env)
                .unwrap();
        assert_eq!(cfg.command, ["python3", "./ok.py", "${env:B}"]);

        // Missing variable fails naming the variable.
        let err = resolve_inference_config(&base(json!(["${env:MISSING}", "./ok.py"])), &env)
            .unwrap_err();
        assert!(err.to_string().contains("MISSING"), "{err}");

        // Resolved `./` argument not in `files` is rejected, even if value contains `${env:...}`.
        for (val, needle) in [
            ("evil.py", "not in `files`"),
            ("../evil.py", "not in `files`"),
            ("evil${env:X}.py", "not in `files`"),
        ] {
            let env = lookup_from(&[("S", val)]);
            let err = resolve_inference_config(&base(json!(["python3", "./${env:S}"])), &env)
                .unwrap_err();
            assert!(err.to_string().contains(needle), "{val}: {err}");
        }
    }

    #[test]
    fn prepare_requires_declared_env_and_secrets() {
        let node = Node {
            r#use: "std/external".into(),
            r#in: BTreeMap::from([("data".into(), "http.rows".into())]),
            with: Some(json!({
                "command": ["sh", "./a.sh"],
                "files": ["a.sh"],
                "inputs": {"data": "dataset"},
                "outputs": {},
                "env": ["MY_VAR"],
                "secrets": ["API_KEY"],
            })),
        };
        let empty_env = lookup_from(&[("PATH", "/usr/bin")]);
        let secrets = MemorySecretProvider::default();
        let err = PreparedScript::prepare(&node, None, PathBuf::new(), &secrets, &empty_env)
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("MY_VAR"),
            "unset env must fail at load: {err}"
        );

        let with_env = lookup_from(&[("PATH", "/usr/bin"), ("MY_VAR", "val")]);
        let err = PreparedScript::prepare(&node, None, PathBuf::new(), &secrets, &with_env)
            .err()
            .unwrap();
        assert!(
            matches!(err, Error::Secret(_)) && err.to_string().contains("API_KEY"),
            "{err:?}"
        );

        let secrets = secrets.with_secret("API_KEY", "s3cr3t");
        let prep =
            PreparedScript::prepare(&node, None, PathBuf::new(), &secrets, &with_env).unwrap();
        assert_eq!(
            prep.env,
            [
                ("PATH".into(), "/usr/bin".into()),
                ("MY_VAR".into(), "val".into()),
                ("API_KEY".into(), "s3cr3t".into()),
            ]
        );
        assert_eq!(prep.secret_values, ["s3cr3t"]);
    }

    #[test]
    fn build_inputs_strips_target_from_every_connected_input() {
        let row = |v: Value| serde_json::from_value::<Row>(v).unwrap();
        let spec = InputSpec {
            required: BTreeMap::from([
                ("a".into(), vec!["x".into()]),
                ("b".into(), vec!["z".into()]),
            ]),
            target: Some("y".into()),
        };
        let inputs = vec![
            (
                "a".into(),
                Arc::new(vec![
                    row(json!({"x": 1, "y": "target_a", "extra": true})),
                    row(json!({"x": 2, "y": "target_a2"})),
                ]),
            ),
            (
                "b".into(),
                Arc::new(vec![
                    row(json!({"z": 10, "y": "target_b"})),
                    row(json!({"z": 20})),
                ]),
            ),
        ];
        assert_eq!(
            spec.build_inputs(&inputs, 2).unwrap(),
            vec![
                json!({"a": {"x": 1, "extra": true}, "b": {"z": 10}}),
                json!({"a": {"x": 2}, "b": {"z": 20}}),
            ]
        );

        // Missing required column on port `b` at row 1 is refused with row index and column name.
        let bad_inputs = vec![
            inputs[0].clone(),
            (
                "b".into(),
                Arc::new(vec![
                    row(json!({"z": 10})),
                    row(json!({"y": "only_target"})),
                ]),
            ),
        ];
        match spec.build_inputs(&bad_inputs, 2) {
            Err(NodeError::Refused {
                index: Some(1),
                why,
            }) => assert_eq!(why, "missing column 'z'"),
            other => panic!("expected Refused at row 1, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn workdir_layout_readonly_state_target_strip_and_single_input_shape() {
        use std::os::unix::fs::PermissionsExt;

        use mallops_core::CancelSource;

        use super::super::{Column, ColumnType};

        let tmp = tempfile::tempdir().unwrap();
        let pkg_dir = tmp.path().join("package");
        let files_src = pkg_dir.join("files");
        let state_src = pkg_dir.join("state");
        std::fs::create_dir_all(&files_src).unwrap();
        std::fs::create_dir_all(&state_src).unwrap();
        std::fs::write(state_src.join("learned.txt"), "coef=42").unwrap();

        // Direct executable script (no `sh` wrapper): proves `files/` is marked executable.
        let py = r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

cfg = json.loads(Path("config.json").read_text())
state_val = Path("state/learned.txt").read_text()
# Try writing to state/learned.txt — must fail (read-only).
try:
    Path("state/learned.txt").write_text("tamper")
    ro = False
except OSError:
    ro = True

print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    outs = []
    for row in req["inputs"]:
        outs.append({
            "cwd": os.getcwd(),
            "phase": cfg["phase"],
            "run_id": cfg["run_id"],
            "input_columns": cfg["input_columns"],
            "state": state_val,
            "ro": ro,
            "row": row,
        })
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#;
        std::fs::write(files_src.join("run.py"), py).unwrap();
        // Deliberately non-executable in package source.
        std::fs::set_permissions(
            files_src.join("run.py"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();

        // Shared script with TWO inputs in build (`a`, `b`), but only ONE (`a`) connected here.
        let step_cfg = ExternalConfig::parse(&json!({
            "command": ["./run.py"],
            "files": ["run.py"],
            "inputs": {"a": "dataset", "b": "dataset"},
            "outputs": {"data": "dataset"},
            "target": "y",
        }))
        .unwrap();
        let input_columns = BTreeMap::from([(
            "a".to_owned(),
            vec![Column {
                name: "x".into(),
                ty: ColumnType::Int64,
            }],
        )]);
        let step = Step::Rows {
            config: Box::new(step_cfg),
            input_columns,
            output_columns: None,
        };
        let node = Node {
            r#use: "std/external".into(),
            r#in: BTreeMap::from([("a".into(), "http.rows".into())]),
            with: None,
        };
        let secrets = MemorySecretProvider::default();
        let prep = PreparedScript::prepare(&node, Some(&step), pkg_dir.clone(), &secrets, &|n| {
            std::env::var(n).ok()
        })
        .unwrap();

        let workdir = tmp.path().join("work").join("000");
        let dir_guard: Arc<dyn Any + Send + Sync> = Arc::new(());
        let script = prep.start(workdir.clone(), dir_guard).await.unwrap();
        let cancel = CancelSource::new().token();

        // Missing required column `x` is refused before calling the script.
        let bad_row: Row = serde_json::from_value(json!({"z": 1})).unwrap();
        let bad_inputs = BTreeMap::from([("a", Arc::new(vec![bad_row]))]);
        match script.run(&bad_inputs, 1, &cancel).await {
            Err(NodeError::Refused {
                index: Some(0),
                why,
            }) => assert_eq!(why, "missing column 'x'"),
            other => panic!("expected Refused, got {other:?}"),
        }

        // Good row with `target` (`y`) and extra column `extra`: `y` stripped, `extra` kept,
        // single connected input sends row directly (not `{"a": row}`).
        let good_row: Row =
            serde_json::from_value(json!({"x": 7, "y": 99, "extra": "ok"})).unwrap();
        let good_inputs = BTreeMap::from([("a", Arc::new(vec![good_row]))]);
        let out = script.run(&good_inputs, 1, &cancel).await.unwrap();
        assert_eq!(out.len(), 1);
        let ans = &out[0];
        assert_eq!(ans["phase"], "inference");
        assert_eq!(ans["run_id"], Value::Null);
        assert_eq!(
            ans["input_columns"],
            json!({"a": [{"name": "x", "type": "int64"}]})
        );
        assert_eq!(ans["state"], "coef=42");
        assert_eq!(ans["ro"], true);
        assert_eq!(ans["row"], json!({"x": 7, "extra": "ok"}));
        let ran_in = PathBuf::from(ans["cwd"].as_str().unwrap());
        assert!(
            !ran_in.starts_with(&pkg_dir),
            "must not run inside package copy"
        );

        // Drop script: worker stops and `state/learned.txt` becomes writable again so cleanup works.
        drop(script);
        std::fs::remove_dir_all(&workdir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn abandoned_start_still_cleans_up_readonly_state() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let pkg_dir = root.join("package");
        let files_src = pkg_dir.join("files");
        let state_src = pkg_dir.join("state");
        std::fs::create_dir_all(&files_src).unwrap();
        std::fs::create_dir_all(&state_src).unwrap();
        std::fs::write(state_src.join("learned.txt"), "coef=42").unwrap();
        let started = tempfile::tempdir().unwrap();
        let marker = started.path().join("spawned");
        let sh = format!(
            "echo started > '{}'\nwhile true; do sleep 1; done\n",
            marker.display()
        );
        std::fs::write(files_src.join("hang.sh"), sh).unwrap();

        let step_cfg = ExternalConfig::parse(&json!({
            "command": ["/bin/sh", "./hang.sh"],
            "files": ["hang.sh"],
            "inputs": {"data": "dataset"},
            "outputs": {},
        }))
        .unwrap();
        let step = Step::Rows {
            config: Box::new(step_cfg),
            input_columns: BTreeMap::new(),
            output_columns: None,
        };
        let node = Node {
            r#use: "std/external".into(),
            r#in: BTreeMap::from([("data".into(), "http.rows".into())]),
            with: None,
        };
        let secrets = MemorySecretProvider::default();
        let prep = PreparedScript::prepare(&node, Some(&step), pkg_dir, &secrets, &|n| {
            std::env::var(n).ok()
        })
        .unwrap();

        let workdir = root.join("work").join("000");
        let dir_guard: Arc<dyn Any + Send + Sync> = Arc::new(tmp);
        {
            let mut fut = std::pin::pin!(prep.start(workdir, dir_guard));
            // Poll until the script has spawned (so staging finished and `state/` is read-only),
            // then drop the future at the end of this block.
            tokio::select! {
                _ = &mut fut => panic!("hanging script should not become ready"),
                () = async {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                    while !marker.exists() {
                        assert!(tokio::time::Instant::now() < deadline, "script never spawned");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                } => {}
            }
        }
        assert!(
            !root.exists(),
            "tempdir must be cleaned up when startup is abandoned"
        );
    }
}
