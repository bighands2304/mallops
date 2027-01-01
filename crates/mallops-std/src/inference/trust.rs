//! Shared trust checks for `mallops-graph` packages (ADR-0024 D14), used by `serve` and
//! `std/deploy.*`.

use std::collections::BTreeSet;

use mallops_core::{ArtifactId, Error};
use serde::Deserialize;
use serde_json::Value;

use super::package::SUMMARY;
use crate::predictor::PredictorRegistry;

/// `metadata.inference` of the package of a graph (ADR-0024 D6). An unknown field is an error: it
/// may ask for something that is not checked here.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Summary {
    pub(crate) source: String,
    #[serde(rename = "sinks")]
    _sinks: Vec<String>,
    pub(crate) flavors: BTreeSet<String>,
    pub(crate) code: BTreeSet<String>,
    pub(crate) env: BTreeSet<String>,
    pub(crate) secrets: BTreeSet<String>,
    pub(crate) connections: Vec<Connection>,
    pub(crate) tls_files: BTreeSet<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Connection {
    pub(crate) node: String,
    pub(crate) url: String,
}

/// What a graph package asks for that the caller did not allow (ADR-0024 D14). Each field holds
/// the formatted `  <kind>: <names>\n` lines of that refusal, or `None` when allowed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Denied {
    pub(crate) code: Option<String>,
    pub(crate) io: Option<String>,
}

impl Summary {
    /// Parses `metadata.inference` of a graph package; an unknown or missing field is an error.
    pub(crate) fn parse(value: &Value) -> Result<Self, Error> {
        // The error quotes field names of the package: escaped, like those of `line`.
        Self::deserialize(value).map_err(|e| {
            let e = e.to_string();
            crate::package::bad(format!("`metadata.{SUMMARY}`: {}", e.escape_debug()))
        })
    }

    /// What it uses of the machine and `other` does not: a line for each kind, empty if nothing.
    pub(crate) fn io_beyond(&self, other: &Self) -> String {
        let connections = |s: &Self| -> BTreeSet<String> {
            let all = s.connections.iter();
            all.map(|c| format!("{} ({})", c.url, c.node)).collect()
        };
        line("env", &(&self.env - &other.env))
            + &line("secrets", &(&self.secrets - &other.secrets))
            + &line("connections", &(&connections(self) - &connections(other)))
            + &line("TLS files", &(&self.tls_files - &other.tls_files))
    }

    /// Checks whether `trust_code` and `trust_io` allow what `self` asks for. Returns `None` when
    /// everything is allowed, or the refused parts for the caller to format with its own hints.
    pub(crate) fn check(
        &self,
        predictors: &PredictorRegistry,
        trust_code: bool,
        trust_io: bool,
    ) -> Option<Denied> {
        let code = (!trust_code)
            .then(|| {
                let flavors = self.flavors.iter().filter(|f| predictors.executes_code(f));
                line("code", &self.code) + &line("flavors", flavors)
            })
            .filter(|s| !s.is_empty());
        let io = (!trust_io)
            .then(|| self.io_beyond(&Self::default()))
            .filter(|s| !s.is_empty());
        (code.is_some() || io.is_some()).then_some(Denied { code, io })
    }
}

impl Denied {
    /// Formats the refusal(s) for package `id`, appending the caller's hint to each.
    pub(crate) fn error(&self, id: &ArtifactId, code_hint: &str, io_hint: &str) -> Error {
        let mut refused = Vec::new();
        if let Some(code) = &self.code {
            refused.push(format!(
                "package {id} runs its own code, which is not allowed by default:\n{code}{code_hint}"
            ));
        }
        if let Some(io) = &self.io {
            refused.push(format!(
                "package {id} uses the environment of this machine, which is not allowed by \
                 default:\n{io}{io_hint}"
            ));
        }
        Error::Config(refused.join("\n"))
    }
}

/// `  <kind>: <names>` and a newline, or nothing without names. They come from a package not yet
/// trusted: escaped, they cannot add lines or control codes to the message.
pub(crate) fn line<'a>(kind: &str, names: impl IntoIterator<Item = &'a String>) -> String {
    let names: Vec<_> = names
        .into_iter()
        .map(|n| n.escape_debug().to_string())
        .collect();
    if names.is_empty() {
        return String::new();
    }
    format!("  {kind}: {}\n", names.join(", "))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use mallops_core::{Artifact, BoxFuture};
    use serde_json::json;

    use super::*;
    use crate::predictor::{LoadedPredictor, Predictor};

    pub(crate) struct CodeFlavor(pub(crate) &'static str);

    impl Predictor for CodeFlavor {
        fn flavors(&self) -> &[&str] {
            std::slice::from_ref(&self.0)
        }
        fn executes_code(&self) -> bool {
            true
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            unreachable!()
        }
    }

    fn base() -> Value {
        json!({
            "source": "std/source.http",
            "sinks": ["std/sink.reply"],
            "flavors": ["safe"],
            "code": [],
            "env": [],
            "secrets": [],
            "connections": [],
            "tls_files": [],
        })
    }

    #[test]
    fn parse_rejects_unknown_fields_and_escapes_names() {
        let mut v = base();
        v["extra\nline"] = json!(1);
        let e = Summary::parse(&v).unwrap_err().to_string();
        assert!(e.contains("`metadata.inference`"), "{e}");
        assert!(e.contains("extra\\nline"), "{e}");
        assert!(!e.contains("extra\nline"), "{e}");
    }

    #[test]
    fn check_reports_code_flavors_and_io_with_caller_hints() {
        let mut reg = PredictorRegistry::new();
        reg.register(Arc::new(CodeFlavor("unsafe-pkl"))).unwrap();

        let mut v = base();
        v["flavors"] = json!(["safe", "unsafe-pkl"]);
        v["code"] = json!(["step"]);
        v["env"] = json!(["A"]);
        v["secrets"] = json!(["S"]);
        let s = Summary::parse(&v).unwrap();
        let id = ArtifactId::from_bytes([0xab; 32]);

        let denied = s.check(&reg, false, false).unwrap();
        assert_eq!(
            denied.code.as_deref(),
            Some("  code: step\n  flavors: unsafe-pkl\n")
        );
        assert_eq!(denied.io.as_deref(), Some("  env: A\n  secrets: S\n"));
        let msg = denied.error(&id, "CODE_HINT", "IO_HINT").to_string();
        assert!(
            msg.contains("CODE_HINT") && msg.contains("IO_HINT"),
            "{msg}"
        );
        assert!(s.check(&reg, true, false).unwrap().code.is_none());
        assert!(s.check(&reg, false, true).unwrap().io.is_none());
        assert!(s.check(&reg, true, true).is_none());
    }
}
