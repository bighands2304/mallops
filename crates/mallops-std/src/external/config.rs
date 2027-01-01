//! Configuration of `std/external` (`with:`), shared by the block (`external`) and by
//! `std/inference` / `InferencePackage` (`package`) without making `package` enable `external`
//! (ADR-0024 D9).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use mallops_core::{ArtifactKind, Error, RelPath, ValidationError};
use serde::Deserialize;
use serde_json::Value;

use crate::{has_secret_ref, is_env_name, is_port_name};

/// Default `request_timeout_secs` in `inference` (ADR-0024 D9, D13).
pub(crate) const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 30;

fn default_request_timeout() -> u64 {
    DEFAULT_REQUEST_TIMEOUT_SECS
}

/// Output port declaration: a bare artifact kind, or `{ kind, format }` to set an explicit format.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) enum OutputSpec {
    /// Bare artifact kind (`dataset` and `features` default to format `parquet`).
    Kind(ArtifactKind),
    /// Explicit artifact kind and format.
    Detailed(OutputDetail),
}

/// Output port with an explicit format.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct OutputDetail {
    /// Artifact kind of the port.
    pub(crate) kind: ArtifactKind,
    /// Artifact format of the port (e.g. `parquet`, `csv`, `json`).
    pub(crate) format: String,
}

impl OutputSpec {
    /// Artifact kind of this output port.
    pub(crate) fn kind(&self) -> ArtifactKind {
        match self {
            Self::Kind(k) => *k,
            Self::Detailed(d) => d.kind,
        }
    }

    /// Declared format of this output port: explicit if given, `parquet` for `dataset` and
    /// `features`, none for other kinds (ADR-0024 D3).
    #[cfg(feature = "external")]
    pub(crate) fn format(&self) -> Option<&str> {
        match self {
            Self::Detailed(d) => Some(&d.format),
            Self::Kind(ArtifactKind::Dataset | ArtifactKind::Features) => Some("parquet"),
            Self::Kind(_) => None,
        }
    }
}

/// Columns the script needs in an inference request: a list, or a map from input port name to list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) enum ReadColumns {
    /// Column names for the single connected input port.
    One(Vec<String>),
    /// Column names for each connected input port.
    ByInput(BTreeMap<String, Vec<String>>),
}

/// `with:` of `std/external`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct ExternalConfig {
    /// Program and arguments; those starting with `./` or `../` are resolved against mallops'
    /// working directory (or against `files` when `files` is set).
    pub(crate) command: Vec<String>,
    /// Files next to `mallops.yaml` that go into the package (relative regular paths).
    #[serde(default)]
    pub(crate) files: Vec<String>,
    /// Flavor set on every `model` port.
    #[serde(default)]
    pub(crate) flavor: Option<String>,
    /// Free-form object written to `config.json`.
    #[serde(default)]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Option<BTreeMap<String, serde_json::Value>>")
    )]
    pub(crate) params: Option<Value>,
    /// Columns the script needs in an inference request: a list, or a map from input port to list.
    #[serde(default)]
    pub(crate) columns: Option<ReadColumns>,
    /// Target column present only in `build`, excluded from inference requests.
    #[serde(default)]
    pub(crate) target: Option<String>,
    /// Host environment variable names passed to the child.
    #[serde(default)]
    pub(crate) env: Vec<String>,
    /// Secret names, passed to the command as environment variables of the same name.
    #[serde(default)]
    pub(crate) secrets: Vec<String>,
    /// Kill the command in `build` after this many seconds.
    #[serde(default)]
    pub(crate) timeout_secs: Option<u64>,
    /// Timeout in seconds for startup and each request in `inference` (default 30).
    #[serde(default = "default_request_timeout")]
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    pub(crate) request_timeout_secs: u64,
    /// Bytes of stdout and of stderr kept from the command (default 1 MiB).
    #[serde(default)]
    pub(crate) log_cap_bytes: Option<usize>,
    /// Files (relative to mallops' working directory) whose path and content make the block
    /// cacheable; cannot be combined with `files`.
    #[serde(default)]
    pub(crate) watch_files: Vec<PathBuf>,
    /// Input ports (name → kind), all required in `build`; may be empty.
    pub(crate) inputs: BTreeMap<String, ArtifactKind>,
    /// Output ports (name → kind or `{ kind, format }`), all required in `build`; `{}` only with
    /// `files`.
    pub(crate) outputs: BTreeMap<String, OutputSpec>,
}

impl ExternalConfig {
    /// Deserializes and checks `with:` for a `build` or shared `std/external` block.
    ///
    /// Every error is returned together with its path relative to `with` (e.g. `command[0]`,
    /// `outputs.step`).
    pub(crate) fn parse(with: &Value) -> Result<Self, Vec<ValidationError>> {
        Self::parse_inner(with, false)
    }

    /// Deserializes and checks `with:` for an inference-only `std/external` node (ADR-0024 D9,
    /// D18): requires `files`, requires `outputs: {}`, and allows `${env:...}` only in `command`
    /// (refusing `${env:MALLOPS_SECRET_*}`).
    #[cfg(feature = "package")]
    pub(crate) fn parse_inference(with: &Value) -> Result<Self, Vec<ValidationError>> {
        Self::parse_inner(with, true)
    }

    fn parse_inner(with: &Value, inference_only: bool) -> Result<Self, Vec<ValidationError>> {
        let mut errs = Vec::new();
        if inference_only {
            // A variable that is only known when the server starts could not be checked, hashed
            // or shown in the summary of the package.
            for (field, v) in with.as_object().into_iter().flatten() {
                if field != "command" && !env_names(v).is_empty() {
                    errs.push(ValidationError::new(
                        field,
                        "`${env:...}` is allowed only in `command`",
                    ));
                }
            }
            if !errs.is_empty() {
                return Err(errs);
            }
        }
        let cfg =
            Self::deserialize(with).map_err(|e| vec![ValidationError::new("", e.to_string())])?;
        cfg.check(with, inference_only, &mut errs);
        if errs.is_empty() { Ok(cfg) } else { Err(errs) }
    }

    fn check(&self, with: &Value, inference_only: bool, errs: &mut Vec<ValidationError>) {
        let mut err = |path: String, message: String| {
            errs.push(ValidationError::new(path, message));
        };

        for (field, v) in with.as_object().into_iter().flatten() {
            if has_secret_ref(v) {
                err(
                    field.clone(),
                    "`${secret:...}` is not resolved here, use `secrets:` to pass a secret as an \
                     environment variable"
                        .into(),
                );
            }
        }

        let mut files = BTreeSet::new();
        for (i, f) in self.files.iter().enumerate() {
            match script_path(f) {
                Ok(p) => _ = files.insert(p),
                Err(e) => err(format!("files[{i}]"), e.to_string()),
            }
        }
        if !self.files.is_empty() && !self.watch_files.is_empty() {
            err(
                "watch_files".into(),
                "`watch_files` cannot be used together with `files`".into(),
            );
        }
        if inference_only && self.files.is_empty() {
            err(
                "files".into(),
                "is required for a node that is only in `inference`".into(),
            );
        }

        match self.command.first() {
            None => err("command".into(), "command must not be empty".into()),
            Some(program) if program.is_empty() => {
                err("command[0]".into(), "command[0] must not be empty".into());
            }
            _ => {}
        }
        for (i, arg) in self.command.iter().enumerate() {
            let vars = env_names_in_str(arg);
            if inference_only {
                for name in &vars {
                    if name.to_ascii_uppercase().starts_with("MALLOPS_SECRET_") {
                        err(
                            format!("command[{i}]"),
                            format!("`${{env:{name}}}` is a secret: name it in `secrets`"),
                        );
                    }
                }
            }
            if !self.files.is_empty() {
                if arg.starts_with("../") {
                    err(
                        format!("command[{i}]"),
                        format!("`{arg}` is not allowed with `files`"),
                    );
                } else if arg.starts_with("./")
                    && vars.is_empty()
                    && !script_path(arg).is_ok_and(|p| files.contains(&p))
                {
                    err(
                        format!("command[{i}]"),
                        format!("`{arg}` is not in `files`"),
                    );
                }
            }
        }

        if self.params.as_ref().is_some_and(|p| !p.is_object()) {
            err("params".into(), "params must be an object".into());
        }

        let mut seen = BTreeSet::new();
        for (field, names) in [("env", &self.env), ("secrets", &self.secrets)] {
            for (i, name) in names.iter().enumerate() {
                let upper = name.to_ascii_uppercase();
                let message = if !is_env_name(name) {
                    "is not a valid variable name ([A-Za-z_][A-Za-z0-9_]*)"
                } else if upper == "PATH" || upper == "SYSTEMROOT" || upper.starts_with("MALLOPS_")
                {
                    "is reserved and set by mallops"
                } else if !seen.insert(upper) {
                    "is listed more than once in env/secrets"
                } else {
                    continue;
                };
                err(format!("{field}[{i}]"), format!("`{name}` {message}"));
            }
        }

        if self.timeout_secs == Some(0) {
            err(
                "timeout_secs".into(),
                "timeout_secs must be greater than 0".into(),
            );
        }
        if self.request_timeout_secs == 0 {
            err(
                "request_timeout_secs".into(),
                "request_timeout_secs must be greater than 0".into(),
            );
        }
        if self.log_cap_bytes == Some(0) {
            err(
                "log_cap_bytes".into(),
                "log_cap_bytes must be greater than 0".into(),
            );
        }

        for name in self.inputs.keys() {
            if !is_port_name(name) {
                err(
                    format!("inputs.{name}"),
                    format!("port `{name}` must match [a-z][a-z0-9_]*"),
                );
            }
        }
        for (name, spec) in &self.outputs {
            if !is_port_name(name) {
                err(
                    format!("outputs.{name}"),
                    format!("port `{name}` must match [a-z][a-z0-9_]*"),
                );
            }
            if let OutputSpec::Detailed(d) = spec
                && d.format.is_empty()
            {
                err(
                    format!("outputs.{name}.format"),
                    "format must not be empty".into(),
                );
            }
            if !self.files.is_empty() && name == "step" {
                err(
                    "outputs.step".into(),
                    "output `step` is reserved when `files` is set".into(),
                );
            }
        }
        if inference_only {
            if !self.outputs.is_empty() {
                err(
                    "outputs".into(),
                    "must be `{}` for a node that is only in `inference`".into(),
                );
            }
        } else if self.outputs.is_empty() && self.files.is_empty() {
            err(
                "outputs".into(),
                "outputs must declare at least one port unless `files` is set".into(),
            );
        }

        if self.flavor.is_some()
            && !self
                .inputs
                .values()
                .copied()
                .chain(self.outputs.values().map(OutputSpec::kind))
                .any(|k| k == ArtifactKind::Model)
        {
            err(
                "flavor".into(),
                "flavor requires at least one port of kind `model`".into(),
            );
        }

        if let Some(ReadColumns::ByInput(columns)) = &self.columns {
            for name in columns.keys().filter(|n| !self.inputs.contains_key(*n)) {
                err(format!("columns.{name}"), "is not one of `inputs`".into());
            }
        }
        if self.target.as_deref() == Some("") {
            err("target".into(), "must not be empty".into());
        }
        if let (Some(target), Some(columns)) = (&self.target, &self.columns)
            && match columns {
                ReadColumns::One(c) => c.contains(target),
                ReadColumns::ByInput(c) => c.values().any(|c| c.contains(target)),
            }
        {
            err(
                "columns".into(),
                "must not contain `target`: a request does not have it".into(),
            );
        }
    }

    /// Whether any output port has kind `model`.
    #[cfg(feature = "external")]
    pub(crate) fn has_model_output(&self) -> bool {
        self.outputs
            .values()
            .any(|spec| spec.kind() == ArtifactKind::Model)
    }

    /// The columns explicitly declared in `columns` for `port`, if any.
    #[cfg(feature = "package")]
    pub(crate) fn reads(&self, port: &str) -> Option<&[String]> {
        match self.columns.as_ref()? {
            ReadColumns::One(c) => Some(c),
            ReadColumns::ByInput(c) => c.get(port).map(Vec::as_slice),
        }
    }
}

/// An item of `files`: `./a.py` and `a.py` are the same file.
pub(crate) fn script_path(file: &str) -> Result<RelPath, Error> {
    RelPath::parse(file.trim_start_matches("./"))
}

/// Names of every `${env:NAME}` in `s`.
fn env_names_in_str(s: &str) -> BTreeSet<String> {
    s.split("${env:")
        .skip(1)
        .filter_map(|part| Some(part.split_once('}')?.0.to_owned()))
        .collect()
}

/// Names of every `${env:NAME}` in the strings of `v`.
pub(crate) fn env_names(v: &Value) -> BTreeSet<String> {
    match v {
        Value::String(s) => env_names_in_str(s),
        Value::Array(a) => a.iter().flat_map(env_names).collect(),
        Value::Object(o) => o.values().flat_map(env_names).collect(),
        _ => BTreeSet::new(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn paths(with: Value) -> Vec<String> {
        match ExternalConfig::parse(&with) {
            Ok(_) => Vec::new(),
            Err(errs) => errs.into_iter().map(|e| e.path).collect(),
        }
    }

    fn base(extra: Value) -> Value {
        let mut cfg = json!({
            "command": ["python3", "./run.py"],
            "inputs": { "data": "dataset" },
            "outputs": { "out": "dataset" },
        });
        cfg.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        cfg
    }

    #[test]
    fn files_rules_and_command_paths() {
        // `./a.py` and `a.py` are equivalent.
        assert_eq!(
            paths(base(json!({
                "command": ["python3", "./a.py"],
                "files": ["a.py"],
            }))),
            Vec::<String>::new()
        );
        assert_eq!(
            paths(base(json!({
                "command": ["python3", "./a.py"],
                "files": ["./a.py"],
            }))),
            Vec::<String>::new()
        );
        // Unlisted `./`, `../`, traversal and absolute paths in `files`, and `watch_files` + `files`.
        assert_eq!(
            paths(base(json!({
                "command": ["python3", "./missing.py", "../up.py"],
                "files": ["a.py", "../bad.py", "/abs.py"],
                "watch_files": ["a.py"],
            }))),
            vec![
                "files[1]",
                "files[2]",
                "watch_files",
                "command[1]",
                "command[2]",
            ]
        );
        // Without `files`, `./` and `../` are allowed.
        assert_eq!(
            paths(base(json!({ "command": ["python3", "./x.py", "../y.py"] }))),
            Vec::<String>::new()
        );
    }

    #[test]
    fn outputs_formats_empty_and_reserved_step() {
        assert_eq!(
            paths(base(json!({
                "outputs": {
                    "a": "dataset",
                    "b": { "kind": "dataset", "format": "csv" },
                    "c": { "kind": "metrics", "format": "json" },
                }
            }))),
            Vec::<String>::new()
        );
        // `outputs: {}` allowed only with `files`.
        assert_eq!(paths(base(json!({ "outputs": {} }))), vec!["outputs"]);
        assert_eq!(
            paths(base(json!({
                "command": ["python3", "./a.py"],
                "files": ["a.py"],
                "outputs": {},
            }))),
            Vec::<String>::new()
        );
        // Output `step` refused with `files`, allowed without.
        assert_eq!(
            paths(base(json!({
                "command": ["python3", "./a.py"],
                "files": ["a.py"],
                "outputs": { "step": "dataset" },
            }))),
            vec!["outputs.step"]
        );
        assert_eq!(
            paths(base(json!({ "outputs": { "step": "dataset" } }))),
            Vec::<String>::new()
        );
        // Empty format refused.
        assert_eq!(
            paths(base(json!({
                "outputs": { "a": { "kind": "dataset", "format": "" } }
            }))),
            vec!["outputs.a.format"]
        );
    }

    #[test]
    fn columns_target_and_request_timeout() {
        let cfg = ExternalConfig::parse(&base(json!({
            "columns": ["x"],
            "target": "y",
        })))
        .unwrap();
        assert_eq!(cfg.request_timeout_secs, DEFAULT_REQUEST_TIMEOUT_SECS);
        assert_eq!(cfg.target.as_deref(), Some("y"));

        assert_eq!(
            paths(base(json!({
                "inputs": { "a": "dataset", "b": "dataset" },
                "columns": { "a": ["x"], "nope": ["z"] },
                "target": "",
                "request_timeout_secs": 0,
            }))),
            vec!["request_timeout_secs", "columns.nope", "target"]
        );

        // `target` is not in a request, so the script cannot need it there.
        for columns in [json!(["x", "y"]), json!({ "data": ["x", "y"] })] {
            assert_eq!(
                paths(base(json!({ "columns": columns, "target": "y" }))),
                vec!["columns"]
            );
        }
    }

    #[cfg(feature = "package")]
    #[test]
    fn inference_only_rules() {
        let inf = |v: Value| -> Vec<String> {
            match ExternalConfig::parse_inference(&v) {
                Ok(_) => Vec::new(),
                Err(errs) => errs.into_iter().map(|e| e.path).collect(),
            }
        };
        assert_eq!(
            inf(json!({
                "command": ["${env:PYTHON}", "./a.py", "./${env:EXTRA}"],
                "files": ["a.py"],
                "inputs": { "data": "dataset" },
                "outputs": {},
                "columns": ["x"],
                "request_timeout_secs": 5,
            })),
            Vec::<String>::new()
        );
        assert_eq!(
            inf(json!({
                "command": ["python3"],
                "inputs": { "data": "dataset" },
                "outputs": { "out": "dataset" },
            })),
            vec!["files", "outputs"]
        );
        assert_eq!(
            inf(json!({
                "command": ["python3"],
                "inputs": { "data": "dataset" },
                "outputs": {},
            })),
            vec!["files"]
        );
        assert_eq!(
            inf(json!({
                "command": ["${env:mallops_secret_x}"],
                "files": ["a.py"],
                "inputs": { "data": "dataset" },
                "outputs": {},
            })),
            vec!["command[0]"]
        );
        assert_eq!(
            inf(json!({
                "command": ["python3"],
                "files": ["a.py"],
                "inputs": { "data": "dataset" },
                "outputs": {},
                "columns": ["${env:X}"],
            })),
            vec!["columns"]
        );
    }
}
