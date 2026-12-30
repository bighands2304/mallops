//! Typed `mallops.yaml` configuration (SPEC §5).
//!
//! `${env:NAME}` values are interpolated at load time; `${secret:NAME}` references stay
//! symbolic and are resolved on demand through `Context::secret` (ADR-0007 D7).

#[cfg(feature = "yaml")]
mod interp;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{BlockRef, Error};

pub(crate) fn default_host() -> String {
    "127.0.0.1".to_owned()
}

pub(crate) fn default_port() -> u16 {
    8080
}

/// The error of a file with `serve` and one of the sections `build` and `inference`.
pub(crate) const SERVE_WITH_SECTIONS: &str =
    "cannot be used with `build` or `inference`: put the source and the sinks in `inference`";

const DEFAULT_MQTT_QOS: u8 = 1;
const DEFAULT_MQTT_KEEP_ALIVE_SECS: u16 = 30;
const DEFAULT_MQTT_SESSION_EXPIRY_SECS: u32 = 86_400; // 1 day

const fn default_mqtt_qos() -> u8 {
    DEFAULT_MQTT_QOS
}

const fn default_mqtt_keep_alive_secs() -> u16 {
    DEFAULT_MQTT_KEEP_ALIVE_SECS
}

const fn default_mqtt_session_expiry_secs() -> u32 {
    DEFAULT_MQTT_SESSION_EXPIRY_SECS
}

/// Artifact store settings (`store:`); defaults to a local store at `./.mallops`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct StoreConfig {
    /// Store kind (`local`, `memory`, `object`, ...).
    pub kind: String,
    /// Store location: a directory for `local`, a URL (`s3://bucket/prefix`, ...) for `object`.
    pub path: String,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            kind: "local".to_owned(),
            path: "./.mallops".to_owned(),
        }
    }
}

/// One lineage sink (`- sink: json`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct LineageSinkConfig {
    /// Sink name (`json`, `openlineage`, ...).
    pub sink: String,
    /// Sink-specific configuration.
    #[serde(default)]
    pub with: serde_json::Value,
}

/// Lineage settings: `off` or a list of sinks (default `[{ sink: json }]`).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum LineageConfig {
    /// Lineage disabled (`lineage: off`).
    Off,
    /// Lineage emitted to these sinks.
    Sinks(Vec<LineageSinkConfig>),
}

impl Default for LineageConfig {
    fn default() -> Self {
        Self::Sinks(vec![LineageSinkConfig {
            sink: "json".to_owned(),
            with: serde_json::Value::Null,
        }])
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for LineageConfig {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "LineageConfig".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::LineageConfig").into()
    }

    fn json_schema(g: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "`off` or a list of lineage sinks",
            "anyOf": [
                { "const": "off" },
                { "type": "array", "items": g.subschema_for::<LineageSinkConfig>() }
            ]
        })
    }
}

/// JSON Schema of `mallops.yaml`, for editor completion.
#[cfg(feature = "schema")]
#[must_use]
pub fn pipeline_config_json_schema() -> serde_json::Value {
    schemars::schema_for!(PipelineConfig).into()
}

impl Serialize for LineageConfig {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Off => s.serialize_str("off"),
            Self::Sinks(v) => v.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for LineageConfig {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = LineageConfig;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("`off` or a list of lineage sinks")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                if v == "off" {
                    Ok(LineageConfig::Off)
                } else {
                    Err(E::custom(format!(
                        "invalid lineage `{v}`: expected `off` or a list of sinks"
                    )))
                }
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut sinks = Vec::new();
                while let Some(s) = seq.next_element::<LineageSinkConfig>()? {
                    sinks.push(s);
                }
                Ok(LineageConfig::Sinks(sinks))
            }
        }
        d.deserialize_any(V)
    }
}

/// Deserializes a map rejecting duplicate keys (YAML would otherwise keep the last one).
fn unique_map<'de, D, V>(d: D) -> Result<BTreeMap<String, V>, D::Error>
where
    D: Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct M<V>(std::marker::PhantomData<V>);
    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for M<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some((k, v)) = map.next_entry::<String, V>()? {
                if out.contains_key(&k) {
                    return Err(serde::de::Error::custom(format!("duplicate key `{k}`")));
                }
                out.insert(k, v);
            }
            Ok(out)
        }
    }
    d.deserialize_map(M(std::marker::PhantomData))
}

/// The connections of a section: block id to input port to `<block>.<output>`.
pub type Connections = BTreeMap<String, BTreeMap<String, String>>;

/// Deserializes a section, rejecting duplicate block ids and duplicate ports.
fn section<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Connections>, D::Error> {
    #[derive(Deserialize)]
    struct Ports(#[serde(deserialize_with = "unique_map")] BTreeMap<String, String>);
    #[derive(Deserialize)]
    struct Section(#[serde(deserialize_with = "unique_map")] BTreeMap<String, Ports>);
    let section = Option::<Section>::deserialize(d)?;
    Ok(section.map(|s| s.0.into_iter().map(|(id, p)| (id, p.0)).collect()))
}

/// Whether `${env:NAME}` would read a secret (`MALLOPS_SECRET_*`, in any case).
pub(crate) fn is_secret_env(name: &str) -> bool {
    name.to_ascii_uppercase().starts_with("MALLOPS_SECRET_")
}

/// Serde adapter reusing `BlockRef`'s `FromStr`, so reserved prefixes keep their error.
mod block_ref {
    use super::*;

    pub fn serialize<S: Serializer>(b: &BlockRef, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(b)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<BlockRef, D::Error> {
        let s = String::deserialize(d)?;
        BlockRef::from_str(&s).map_err(|e| match e {
            Error::Config(m) => serde::de::Error::custom(m),
            other => serde::de::Error::custom(other),
        })
    }
}

/// One block definition (`blocks.<id>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct BlockConfig {
    /// Block reference (`use:`).
    #[serde(rename = "use", with = "block_ref")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub r#use: BlockRef,
    /// Input wiring: port name to `<block>.<output>` (`in:`). Only in the form of 0.2:
    /// with the sections the connections are in `build`.
    #[serde(rename = "in", default, deserialize_with = "unique_map")]
    pub r#in: BTreeMap<String, String>,
    /// Block-specific configuration (`with:`).
    #[serde(default)]
    pub with: serde_json::Value,
    /// `cache: false` bypasses caching; `None` means the default.
    #[serde(default)]
    pub cache: Option<bool>,
    /// Optional seed for deterministic blocks.
    #[serde(default)]
    pub seed: Option<u64>,
}

/// Serving settings read by `mallops serve` (not a DAG node).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ServeConfig {
    /// Package reference, `<block>.<output>`.
    pub package: String,
    /// Bind host (default `127.0.0.1`).
    #[serde(default = "default_host")]
    pub host: String,
    /// Bind port (default `8080`).
    #[serde(default = "default_port")]
    pub port: u16,
    /// Wire protocol (default `http`).
    #[serde(default)]
    pub transport: Transport,
    /// MQTT 5 serving settings (required when `transport` is `mqtt`).
    #[serde(default)]
    pub mqtt: Option<MqttConfig>,
}

/// Wire protocol of `mallops serve`: one per process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Transport {
    /// HTTP/1.1 with JSON bodies (`POST /predict`).
    #[default]
    Http,
    /// gRPC (`mallops.v1.Predictor/Predict`) with the standard `grpc.health.v1.Health` service.
    Grpc,
    /// MQTT 5 request/response serving (`serve.mqtt`).
    Mqtt,
}

/// MQTT 5 serving settings (`serve.mqtt`, required when `serve.transport` is `mqtt`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct MqttConfig {
    /// MQTT 5 broker connection settings.
    pub connection: MqttConnection,
    /// MQTT topic filter subscribed for inference requests.
    pub request_topic: String,
    /// Optional MQTT response topic or template; when omitted, each request must carry an MQTT 5 response topic.
    #[serde(default)]
    pub response_topic: Option<String>,
    /// Optional MQTT topic or template for failed requests; when omitted, defaults to `<response_topic>/error`.
    #[serde(default)]
    pub error_topic: Option<String>,
    /// Optional MQTT topic for online input drift events.
    #[serde(default)]
    pub drift_topic: Option<String>,
    /// MQTT QoS level for outbound predictions and errors: `0` (at-most-once) or `1` (at-least-once, default `1`).
    #[serde(default = "default_mqtt_qos")]
    #[cfg_attr(feature = "schema", schemars(range(min = 0, max = 1)))]
    pub qos: u8,
}

/// Shared MQTT 5 broker connection settings (`with:` fields of MQTT blocks and `serve.mqtt`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct MqttConnection {
    /// Broker URL: `mqtt://host[:1883]` or `mqtts://host[:8883]`.
    pub url: String,
    /// Fixed MQTT client identifier (required, non-empty; persistent sessions rely on it).
    pub client_id: String,
    /// Keep-alive ping interval in seconds (default 30; must be > 0).
    #[serde(default = "default_mqtt_keep_alive_secs")]
    pub keep_alive_secs: u16,
    /// MQTT 5 session expiry interval in seconds for persistent sessions (default 86400; must be > 0).
    #[serde(default = "default_mqtt_session_expiry_secs")]
    pub session_expiry_secs: u32,
    /// Optional MQTT username.
    #[serde(default)]
    pub username: Option<String>,
    /// Name of the secret holding the MQTT password, resolved through `ctx.secret()`.
    #[serde(default)]
    pub password_secret: Option<String>,
    /// Optional TLS settings (`mqtts://` only).
    #[serde(default)]
    pub tls: Option<MqttTls>,
}

/// Optional TLS settings for an `mqtts://` connection.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct MqttTls {
    /// Path to a PEM CA certificate bundle; when omitted, platform root certificates are used.
    #[serde(default)]
    pub ca: Option<PathBuf>,
    /// Path to a PEM client certificate chain for mTLS (requires `key_secret`).
    #[serde(default)]
    pub cert: Option<PathBuf>,
    /// Name of the secret holding the PEM client private key for mTLS (requires `cert`).
    #[serde(default)]
    pub key_secret: Option<String>,
}

/// Registration of the package of the pipeline in the model registry after a successful run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RegisterConfig {
    /// Registry model name the package is registered under.
    pub model: String,
}

/// Automatic launches of the pipeline, run by `mallops api --triggers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct TriggersConfig {
    /// Cron expressions (five fields, or `@hourly`, `@daily`, `@weekly`), in UTC.
    #[serde(default)]
    pub schedule: Vec<String>,
    /// Starts a run on `POST /v1/triggers/alert` (needs `--triggers`).
    #[serde(default)]
    pub alerts: bool,
    /// Starts a run when a source (no inputs, cache on) changes, every minute (needs `--triggers`).
    #[serde(default)]
    pub new_data: bool,
}

/// Typed `mallops.yaml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PipelineConfig {
    /// Schema version: `1`.
    pub version: u32,
    /// Pipeline name.
    pub name: String,
    /// Artifact store.
    #[serde(default)]
    pub store: StoreConfig,
    /// Lineage sinks.
    #[serde(default)]
    pub lineage: LineageConfig,
    /// Block definitions, by id.
    #[serde(deserialize_with = "unique_map")]
    pub blocks: BTreeMap<String, BlockConfig>,
    /// The DAG that makes the model: `<block>: { <port>: <block>.<output> }`.
    #[serde(default, deserialize_with = "section")]
    pub build: Option<Connections>,
    /// What happens to each request: `<block>: { <port>: <block>.rows }`.
    #[serde(default, deserialize_with = "section")]
    pub inference: Option<Connections>,
    /// The `with` of the blocks that are not in `build`, with the `${env:NAME}` that are set
    /// resolved: only to check them, the literal text is what goes on.
    #[serde(skip)]
    pub(crate) resolved_with: BTreeMap<String, serde_json::Value>,
    /// Optional serving section (form of 0.2).
    #[serde(default)]
    pub serve: Option<ServeConfig>,
    /// Optional post-run registration of the package (needs `inference`, or `serve` in
    /// the form of 0.2).
    #[serde(default)]
    pub register: Option<RegisterConfig>,
    /// Optional automatic launches.
    #[serde(default)]
    pub triggers: Option<TriggersConfig>,
}

impl PipelineConfig {
    /// Whether the file has the form with the sections: `build` or `inference` is there, even
    /// if empty. A file with neither has the form of 0.2.
    #[must_use]
    pub fn has_sections(&self) -> bool {
        self.build.is_some() || self.inference.is_some()
    }

    /// The package of this pipeline as `<node>.<output>`: `inference.package` with the section
    /// `inference`, else `serve.package` (form of 0.2), else none.
    #[must_use]
    pub fn package_ref(&self) -> Option<&str> {
        if self.inference.is_some() {
            return Some("inference.package");
        }
        self.serve.as_ref().map(|s| s.package.as_str())
    }

    pub(crate) fn check_version(&self) -> Result<(), String> {
        match self.version {
            1 => Ok(()),
            v => Err(format!("unsupported version {v} (expected 1)")),
        }
    }
}

#[cfg(feature = "yaml")]
impl PipelineConfig {
    /// Parses a `mallops.yaml` document; `origin` names the source in error messages.
    ///
    /// `env` is the lookup for `${env:NAME}` interpolation. With the sections, the `with` of a block
    /// that is not in `build` stays as written: `${env:NAME}` is resolved when the server starts.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] as `<origin>:<line>:<column>: <message>` on syntax or schema errors.
    pub fn from_yaml_str(
        src: &str,
        origin: &str,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, Error> {
        let mut cfg = Self::parse(src, origin)?;
        cfg.interpolate_env(origin, env, false)?;
        Ok(cfg)
    }

    fn parse(src: &str, origin: &str) -> Result<Self, Error> {
        let cfg: Self = yaml_serde::from_str(src).map_err(|e| {
            Error::Config(match e.location() {
                Some(l) => format!("{origin}:{}:{}: {e}", l.line(), l.column()),
                None => format!("{origin}: {e}"),
            })
        })?;
        cfg.check_version()
            .map_err(|m| Error::Config(format!("{origin}: {m}")))?;
        Ok(cfg)
    }

    /// Interpolates only `blocks.*.with`, lineage sink `with`, `store.path` and `serve.mqtt`;
    /// only `store.path` with `store_only`.
    fn interpolate_env(
        &mut self,
        origin: &str,
        env: &dyn Fn(&str) -> Option<String>,
        store_only: bool,
    ) -> Result<(), Error> {
        let ctx = |what: String, e: Error| match e {
            Error::Config(m) => Error::Config(format!("{origin}: {what}: {m}")),
            other => other,
        };
        interp::interpolate_str(&mut self.store.path, env)
            .map_err(|e| ctx("store.path".into(), e))?;
        if store_only {
            return Ok(());
        }
        if let LineageConfig::Sinks(sinks) = &mut self.lineage {
            for sink in sinks {
                interp::interpolate(&mut sink.with, env)
                    .map_err(|e| ctx(format!("lineage sink `{}`", sink.sink), e))?;
            }
        }
        // An unset variable stays literal, and one that holds a secret is never read.
        let if_set = |n: &str| {
            let value = if is_secret_env(n) { None } else { env(n) };
            Some(value.unwrap_or_else(|| format!("${{env:{n}}}")))
        };
        let old_form = !self.has_sections();
        for (id, b) in &mut self.blocks {
            let in_build = self.build.as_ref().is_some_and(|s| s.contains_key(id));
            if old_form || in_build {
                interp::interpolate(&mut b.with, env)
            } else {
                let mut with = b.with.clone();
                let done = interp::interpolate(&mut with, &if_set);
                self.resolved_with.insert(id.clone(), with);
                done
            }
            .map_err(|e| ctx(format!("block `{id}`"), e))?;
        }
        if let Some(mqtt) = self.serve.as_mut().and_then(|s| s.mqtt.as_mut()) {
            let err = |e| ctx("serve.mqtt".into(), e);
            let mut value =
                yaml_serde::to_value(&*mqtt).map_err(|e| err(Error::Config(e.to_string())))?;
            interpolate_mqtt_value(&mut value, env).map_err(err)?;
            *mqtt = yaml_serde::from_value(value).map_err(|e| err(Error::Config(e.to_string())))?;
        }
        Ok(())
    }

    /// Reads and parses a `mallops.yaml` file.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the file cannot be read or fails [`Self::from_yaml_str`].
    pub fn from_yaml_file(
        path: impl AsRef<std::path::Path>,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, Error> {
        let (src, origin) = read(path.as_ref())?;
        Self::from_yaml_str(&src, &origin, env)
    }

    /// Reads a `mallops.yaml` file to serve a package. With the sections, only `store.path` is
    /// resolved (ADR-0024 D16): everything else stays as written, and the file is not to be
    /// validated. A file of the form of 0.2 is read as by [`Self::from_yaml_file`].
    ///
    /// # Errors
    ///
    /// As [`Self::from_yaml_file`]; also [`Error::Validation`] if `serve` is used with the
    /// sections.
    pub fn from_yaml_file_for_serving(
        path: impl AsRef<std::path::Path>,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, Error> {
        let (src, origin) = read(path.as_ref())?;
        let mut cfg = Self::parse(&src, &origin)?;
        let sections = cfg.has_sections();
        // Without validation, a forgotten `host` of `serve` would apply to the package.
        if sections && cfg.serve.is_some() {
            return Err(Error::validation("serve", SERVE_WITH_SECTIONS));
        }
        cfg.interpolate_env(&origin, env, sections)?;
        Ok(cfg)
    }
}

/// The text of the file and its name in error messages.
#[cfg(feature = "yaml")]
fn read(path: &std::path::Path) -> Result<(String, String), Error> {
    let origin = path.display().to_string();
    let src = std::fs::read_to_string(path).map_err(|e| Error::Config(format!("{origin}: {e}")))?;
    Ok((src, origin))
}

#[cfg(feature = "yaml")]
fn interpolate_mqtt_value(
    v: &mut yaml_serde::Value,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<(), Error> {
    match v {
        yaml_serde::Value::String(s) => {
            interp::interpolate_str(s, env)?;
            if s.contains("${secret:") {
                return Err(Error::Config(
                    "`${secret:...}` is not supported in `serve.mqtt`; use `password_secret` / `tls.key_secret` with the secret name"
                        .into(),
                ));
            }
            Ok(())
        }
        yaml_serde::Value::Sequence(items) => items
            .iter_mut()
            .try_for_each(|i| interpolate_mqtt_value(i, env)),
        yaml_serde::Value::Mapping(map) => map
            .values_mut()
            .try_for_each(|val| interpolate_mqtt_value(val, env)),
        _ => Ok(()),
    }
}

#[cfg(all(test, feature = "yaml"))]
mod tests {
    use super::*;

    const FULL: &str = r#"
version: 1
name: churn-classifier
store:
  kind: local
  path: ./.mallops
lineage:
  - sink: json
  - sink: openlineage
    with: { url: "http://x" }
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data/customers.csv
  features:
    use: std/preprocess.tabular
    in: { data: raw.dataset }
    seed: 42
    with:
      steps:
        - impute: { strategy: median }
  model:
    use: std/external
    in: { train: features.train }
    cache: false
serve:
  package: package.package
  host: 127.0.0.1
  port: 8080
"#;

    #[test]
    fn a_file_to_serve_resolves_only_the_store_path_with_the_sections() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        let env = |n: &str| (n == "DIR").then(|| "d".to_owned());
        let serving = |tail: &str| {
            let head = "version: 1\nname: p\nstore: { path: \"${env:DIR}\" }\n";
            std::fs::write(&file, format!("{head}{tail}")).unwrap();
            PipelineConfig::from_yaml_file_for_serving(&file, &env)
        };
        let rest = "lineage: [ { sink: x, with: { url: \"${env:NO}\" } } ]\n\
                    blocks: { a: { use: std/a, with: { v: \"${env:NO}\" } } }\n";
        let cfg = serving(&format!("{rest}build: {{ a: {{}} }}\n")).unwrap();
        assert_eq!(cfg.store.path, "d");
        assert_eq!(cfg.blocks["a"].with["v"], "${env:NO}");
        let e = serving(rest).unwrap_err().to_string();
        assert!(e.contains("missing environment variable `NO`"), "{e}");
        let cfg = serving("blocks: { a: { use: std/a, with: { v: \"${env:DIR}\" } } }\n").unwrap();
        assert_eq!(cfg.blocks["a"].with["v"], "d");

        // The same error as `validate`.
        let both = "blocks: {}\ninference: {}\nserve: { package: a.b }\n";
        let Err(Error::Validation(got)) = serving(both) else {
            panic!("`serve` with the sections was accepted");
        };
        let Err(Error::Validation(all)) = parse(&format!("version: 1\nname: p\n{both}"))
            .unwrap()
            .validate(&crate::BlockRegistry::new())
        else {
            panic!("`validate` accepted it");
        };
        assert!(all.contains(&got[0]), "{all:?}");
    }

    fn parse(src: &str) -> Result<PipelineConfig, Error> {
        PipelineConfig::from_yaml_str(src, "t.yaml", &|_| None)
    }

    fn err(src: &str) -> String {
        match parse(src) {
            Err(Error::Config(m)) => m,
            other => panic!("expected Error::Config, got {other:?}"),
        }
    }

    #[test]
    fn package_ref_prefers_the_inference_section() {
        let of = |tail: &str| {
            let yaml = format!("version: 1\nname: p\nblocks: {{}}\n{tail}");
            let cfg = PipelineConfig::from_yaml_str(&yaml, "t", &|_| None).unwrap();
            cfg.package_ref().map(str::to_owned)
        };
        assert_eq!(of("inference: {}\n").as_deref(), Some("inference.package"));
        assert_eq!(of("serve: { package: a.b }\n").as_deref(), Some("a.b"));
        assert_eq!(of("build: {}\n"), None);
        assert_eq!(of(""), None);
    }

    #[test]
    fn full_spec_example() {
        let c = parse(FULL).unwrap();
        assert_eq!((c.version, c.name.as_str()), (1, "churn-classifier"));
        assert_eq!(c.store, StoreConfig::default());
        assert!(matches!(&c.lineage, LineageConfig::Sinks(v) if v.len() == 2));
        assert_eq!(c.blocks.len(), 3);
        assert_eq!(c.blocks["features"].r#in["data"], "raw.dataset");
        assert_eq!(c.blocks["features"].seed, Some(42));
        assert_eq!(c.blocks["model"].cache, Some(false));
        assert_eq!(c.blocks["raw"].cache, None);
        let s = c.serve.unwrap();
        assert_eq!((s.host.as_str(), s.port), ("127.0.0.1", 8080));
    }

    #[test]
    fn defaults_when_omitted() {
        let c = parse("version: 1\nname: p\nblocks:\n  a: { use: std/ingest.csv }\n").unwrap();
        assert_eq!(c.store, StoreConfig::default());
        assert_eq!(c.lineage, LineageConfig::default());
        assert!(c.serve.is_none());
        let c = parse("version: 1\nname: p\nblocks: {}\nserve: { package: a.b }\n").unwrap();
        let s = c.serve.unwrap();
        assert_eq!((s.host.as_str(), s.port), ("127.0.0.1", 8080));
        assert_eq!(s.transport, Transport::Http);
        let c =
            parse("version: 1\nname: p\nblocks: {}\nserve: { package: a.b, transport: grpc }\n")
                .unwrap();
        assert_eq!(c.serve.unwrap().transport, Transport::Grpc);
        assert!(
            err("version: 1\nname: p\nblocks: {}\nserve: { package: a.b, transport: GRPC }\n")
                .contains("http")
        );
    }

    #[test]
    fn triggers_are_optional_and_never_interpolated() {
        let parse = |triggers: &str| {
            let src = format!("version: 1\nname: p\nblocks: {{}}\n{triggers}");
            PipelineConfig::from_yaml_str(&src, "t.yaml", &|_| Some("x".to_owned()))
        };
        assert!(parse("").unwrap().triggers.is_none());
        let t = parse("triggers: {}\n").unwrap().triggers.unwrap();
        assert!(t.schedule.is_empty());
        let c = parse("triggers: { schedule: [\"${env:CRON}\", \"@daily\"] }\n").unwrap();
        assert_eq!(c.triggers.unwrap().schedule, ["${env:CRON}", "@daily"]);
        let e = parse("triggers: { nope: {} }\n").unwrap_err().to_string();
        assert!(e.contains("nope"), "{e}");
        assert!(!t.alerts);
        let c = parse("triggers: { alerts: true }\n").unwrap();
        assert!(c.triggers.unwrap().alerts);
        assert!(!t.new_data);
        let c = parse("triggers: { new_data: true }\n").unwrap();
        assert!(c.triggers.unwrap().new_data);
    }

    #[test]
    fn lineage_off() {
        let c = parse("version: 1\nname: p\nlineage: off\nblocks: {}\n").unwrap();
        assert_eq!(c.lineage, LineageConfig::Off);
        assert!(err("version: 1\nname: p\nlineage: nope\nblocks: {}\n").contains("off"));
    }

    #[test]
    fn unknown_fields_rejected() {
        assert!(err("version: 1\nname: p\nblocks: {}\nbogus: 1\n").contains("bogus"));
    }

    #[test]
    fn reserved_prefixes() {
        for r in ["wasm:a.wasm", "grpc:h:1", "plugin/x"] {
            let e = err(&format!(
                "version: 1\nname: p\nblocks:\n  a: {{ use: \"{r}\" }}\n"
            ));
            assert!(e.contains("not supported yet"), "{e}");
        }
    }

    /// Asserts `t.yaml:<line>:<col>: ` prefix with numeric line and column.
    fn assert_located(e: &str) {
        let rest = e.strip_prefix("t.yaml:").unwrap_or_else(|| panic!("{e}"));
        let mut it = rest.splitn(3, ':');
        let (l, c) = (it.next().unwrap(), it.next().unwrap());
        assert!(
            l.parse::<usize>().is_ok() && c.parse::<usize>().is_ok(),
            "{e}"
        );
        assert!(it.next().is_some_and(|m| m.starts_with(' ')), "{e}");
    }

    #[test]
    fn malformed_yaml_has_location() {
        assert_located(&err("version: 1\nname: [\n")); // syntax
        let e = err("version: 1\nname: p\nblocks:\n  a: { use: Bad }\n"); // schema
        assert_located(&e);
        assert!(
            e.starts_with("t.yaml:4:") && !e.contains("config error"),
            "{e}"
        );
    }

    #[test]
    fn alias_bomb_is_an_error() {
        let mut s = String::from(
            "version: 1\nname: p\nblocks:\n  a:\n    use: std/x\n    with:\n      x0: &a0 [lol, lol, lol, lol, lol, lol, lol, lol, lol]\n",
        );
        for i in 1..12 {
            let refs = vec![format!("*a{}", i - 1); 9].join(", ");
            s.push_str(&format!("      x{i}: &a{i} [{refs}]\n"));
        }
        assert!(err(&s).contains("repetition limit exceeded"));
    }

    #[test]
    fn deep_nesting_is_an_error() {
        let deep = format!("{}1{}", "[".repeat(200), "]".repeat(200));
        let e = err(&format!(
            "version: 1\nname: p\nblocks: {{a: {{use: std/x, with: {deep}}}}}\n"
        ));
        assert!(e.contains("recursion limit exceeded"), "{e}");
        let deep = format!("{}1{}", "[".repeat(5_000), "]".repeat(5_000));
        assert!(parse(&deep).is_err());
    }

    #[test]
    fn lineage_sink_unknown_field_is_located() {
        let e = err("version: 1\nname: p\nlineage: [{ sink: json, bogus: 1 }]\nblocks: {}\n");
        assert!(e.contains("bogus") && !e.contains("Raw"), "{e}");
        assert_located(&e);
    }

    #[test]
    fn version_and_duplicates_rejected() {
        for v in [0, 2, 3] {
            for sections in ["", "build: {}", "inference: {}"] {
                let e = err(&format!(
                    "version: {v}\nname: p\nblocks: {{}}\n{sections}\n"
                ));
                assert!(
                    e.contains(&format!("unsupported version {v} (expected 1)")),
                    "{e}"
                );
            }
        }
        let e = err("version: 1\nname: p\nblocks:\n  a: { use: std/x }\n  a: { use: std/y }\n");
        assert!(e.contains("duplicate"), "{e}");
        let e = err("version: 1\nname: p\nblocks:\n  a: { use: std/x, in: { i: b.c, i: b.d } }\n");
        assert!(e.contains("duplicate"), "{e}");
    }

    #[test]
    fn sections_parse_and_reject_duplicates_at_both_levels() {
        let src = |s: &str| format!("version: 1\nname: p\nblocks: {{}}\n{s}\n");
        let c = parse(&src("build: { a: {}, b: { i: a.out } }")).unwrap();
        assert_eq!(c.build.as_ref().unwrap()["b"]["i"], "a.out");
        assert!(c.build.as_ref().unwrap()["a"].is_empty() && c.inference.is_none());
        // The JSON form reads back, absent sections included.
        let json = serde_json::to_string(&c).unwrap();
        assert_eq!(serde_json::from_str::<PipelineConfig>(&json).unwrap(), c);
        for section in ["build", "inference"] {
            for dup in ["{ a: {}, a: {} }", "{ a: { i: x.y, i: x.z } }"] {
                let e = err(&src(&format!("{section}: {dup}")));
                assert!(e.contains("duplicate key"), "{e}");
                assert_located(&e);
            }
        }
    }

    #[test]
    fn env_of_a_block_outside_build_stays_literal() {
        let src = r#"
version: 1
name: p
blocks:
  a: { use: std/x, with: { p: "${env:SET}" } }
  s: { use: std/x, with: { p: "${env:SET}", q: "${env:UNSET}", r: "${env:Mallops_Secret_X}" } }
build: { a: {} }
inference: { s: {} }
"#;
        let env = |n: &str| {
            assert!(!is_secret_env(n), "{n} was read");
            (n == "SET").then(|| "v".to_owned())
        };
        let c = PipelineConfig::from_yaml_str(src, "t", &env).unwrap();
        assert_eq!(c.blocks["a"].with["p"], "v");
        assert_eq!(c.blocks["s"].with["p"], "${env:SET}");
        assert_eq!(
            c.resolved_with["s"],
            serde_json::json!({ "p": "v", "q": "${env:UNSET}", "r": "${env:Mallops_Secret_X}" })
        );
        assert!(!c.resolved_with.contains_key("a"));
        // Never written out.
        let json = serde_json::to_value(&c).unwrap();
        assert!(json.get("resolved_with").is_none());
        // A block of `build` still needs its variables.
        let e = PipelineConfig::from_yaml_str(&src.replace("a: {}", "a: {}, s: {}"), "t", &env)
            .unwrap_err()
            .to_string();
        assert!(e.contains("block `s`") && e.contains("UNSET"), "{e}");
    }

    #[test]
    fn secret_names_are_validated() {
        for bad in ["${secret:}", "${secret:A${env:B}}"] {
            let e = err(&format!(
                "version: 1\nname: p\nblocks:\n  a: {{ use: std/x, with: {{ t: \"{bad}\" }} }}\n"
            ));
            assert!(e.starts_with("t.yaml: block `a`"), "{e}");
        }
    }

    #[test]
    fn missing_file_names_path() {
        let e = PipelineConfig::from_yaml_file("/nonexistent/mallops.yaml", &|_| None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("/nonexistent/mallops.yaml"), "{e}");
    }

    const SPEC_EXAMPLE: &str = r#"
version: 1
name: churn-classifier
store:
  kind: local
  path: ./.mallops
lineage:
  - sink: json
  - sink: openlineage
    with: { url: "${env:OPENLINEAGE_URL}" }
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data/customers.csv
  features:
    use: std/preprocess.tabular
    in: { data: raw.dataset }
    with:
      target: churned
      steps:
        - impute: { strategy: median }
        - scale: { method: standard }
        - split: { test: 0.2, seed: 42 }
  model:
    use: std/external
    in: { train: features.train }
    with:
      command: ["python", "./train.py"]
      inputs: { train: features }
      outputs: { model: model }
      flavor: sklearn-pickle
      params: { n_estimators: 200 }
  eval:
    use: std/evaluate.classification
    in: { model: model.model, test: features.test }
    with:
      gate: { metric: f1, min: 0.80 }
  package:
    use: std/package
    in: { model: model.model, preprocess: features.transform, metrics: eval.metrics }
serve:
  package: package.package
  host: 127.0.0.1
  port: 8080
"#;

    #[test]
    fn spec_example_interpolates_env() {
        let env = |k: &str| (k == "OPENLINEAGE_URL").then(|| "http://ol:5000".to_owned());
        let c = PipelineConfig::from_yaml_str(SPEC_EXAMPLE, "t.yaml", &env).unwrap();
        let LineageConfig::Sinks(v) = &c.lineage else {
            panic!("expected sinks")
        };
        assert_eq!(v[1].with["url"], "http://ol:5000");
        assert_eq!(c.blocks.len(), 5);
    }

    #[test]
    fn missing_env_names_origin_and_sink() {
        let e = err(SPEC_EXAMPLE);
        assert!(e.contains("t.yaml") && e.contains("openlineage"), "{e}");
        assert!(e.contains("OPENLINEAGE_URL"), "{e}");
    }

    #[test]
    fn env_in_store_path_and_block_with_only() {
        let env = |k: &str| (k == "D").then(|| "/data".to_owned());
        let src = "version: 1\nname: p\nstore: { path: \"${env:D}/s\" }\nblocks:\n  a: { use: std/x, with: { p: \"${env:D}\" }, in: { i: \"${env:NOPE}\" } }\n";
        let c = PipelineConfig::from_yaml_str(src, "t", &env).unwrap();
        assert_eq!(c.store.path, "/data/s");
        assert_eq!(c.blocks["a"].with["p"], "/data");
        assert_eq!(c.blocks["a"].r#in["i"], "${env:NOPE}"); // not interpolated
        let e = PipelineConfig::from_yaml_str(
            "version: 1\nname: p\nblocks:\n  a: { use: std/x, with: { p: \"${env:D}\" } }\n",
            "t",
            &|_| None,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("block `a`"), "{e}");
    }

    #[test]
    fn secret_reference_stays_symbolic() {
        const SENTINEL: &str = "SENTINEL-SECRET-VALUE";
        // the lookup would leak the value if secrets were resolved through it
        let env = |_: &str| Some(SENTINEL.to_owned());
        let src = "version: 1\nname: p\nlineage: [{ sink: s, with: { k: \"${secret:API_TOKEN}\" } }]\nblocks:\n  a: { use: std/x, with: { token: \"${secret:API_TOKEN}\" } }\n";
        let c = PipelineConfig::from_yaml_str(src, "t", &env).unwrap();
        assert_eq!(c.blocks["a"].with["token"], "${secret:API_TOKEN}");
        assert!(
            matches!(&c.lineage, LineageConfig::Sinks(v) if v[0].with["k"] == "${secret:API_TOKEN}")
        );
        let json = serde_json::to_string(&c).unwrap();
        for out in [json, format!("{c:?}")] {
            assert!(!out.contains(SENTINEL));
            assert!(out.contains("${secret:API_TOKEN}") || out.contains("secret:API_TOKEN"));
        }
    }

    #[test]
    fn serve_mqtt_full_example_and_defaults() {
        let full = r#"
version: 1
name: edge-predictor
blocks: {}
serve:
  package: pkg.package
  transport: mqtt
  mqtt:
    connection:
      url: mqtts://broker.local:8883
      client_id: edge-01
      keep_alive_secs: 45
      session_expiry_secs: 3600
      username: alice
      password_secret: MQTT_PASSWORD
      tls:
        ca: /etc/ssl/ca.pem
        cert: /etc/ssl/client.pem
        key_secret: MQTT_CLIENT_KEY
    request_topic: sensors/+/readings
    response_topic: predictions/{topic.1}
    error_topic: errors/{topic.1}
    drift_topic: drift/edge-01
    qos: 0
"#;
        let c = parse(full).unwrap();
        let s = c.serve.unwrap();
        assert_eq!(s.transport, Transport::Mqtt);
        let m = s.mqtt.unwrap();
        assert_eq!(m.connection.url, "mqtts://broker.local:8883");
        assert_eq!(m.connection.client_id, "edge-01");
        assert_eq!(m.connection.keep_alive_secs, 45);
        assert_eq!(m.connection.session_expiry_secs, 3600);
        assert_eq!(m.connection.username.as_deref(), Some("alice"));
        assert_eq!(
            m.connection.password_secret.as_deref(),
            Some("MQTT_PASSWORD")
        );
        let tls = m.connection.tls.unwrap();
        assert_eq!(tls.ca, Some(PathBuf::from("/etc/ssl/ca.pem")));
        assert_eq!(tls.cert, Some(PathBuf::from("/etc/ssl/client.pem")));
        assert_eq!(tls.key_secret.as_deref(), Some("MQTT_CLIENT_KEY"));
        assert_eq!(m.request_topic, "sensors/+/readings");
        assert_eq!(m.response_topic.as_deref(), Some("predictions/{topic.1}"));
        assert_eq!(m.error_topic.as_deref(), Some("errors/{topic.1}"));
        assert_eq!(m.drift_topic.as_deref(), Some("drift/edge-01"));
        assert_eq!(m.qos, 0);

        // Defaults when optional fields are omitted.
        let minimal = r#"
version: 1
name: p
blocks: {}
serve:
  package: a.b
  transport: mqtt
  mqtt:
    connection:
      url: mqtt://127.0.0.1
      client_id: edge-02
    request_topic: sensors/+
"#;
        let m = parse(minimal).unwrap().serve.unwrap().mqtt.unwrap();
        assert_eq!(m.connection.keep_alive_secs, 30);
        assert_eq!(m.connection.session_expiry_secs, 86_400);
        assert_eq!(m.connection.username, None);
        assert_eq!(m.connection.password_secret, None);
        assert_eq!(m.connection.tls, None);
        assert_eq!(m.response_topic, None);
        assert_eq!(m.error_topic, None);
        assert_eq!(m.drift_topic, None);
        assert_eq!(m.qos, 1);

        // `serve.mqtt` defaults to `None` when omitted.
        let no_mqtt = parse("version: 1\nname: p\nblocks: {}\nserve: { package: a.b }\n").unwrap();
        assert_eq!(no_mqtt.serve.unwrap().mqtt, None);
    }

    #[test]
    fn serve_mqtt_rejects_unknown_keys_literal_password_and_secret_refs() {
        let yaml = |mqtt: &str| {
            format!(
                "version: 1\nname: p\nblocks: {{}}\nserve:\n  package: a.b\n  transport: mqtt\n  mqtt:\n{mqtt}"
            )
        };
        // Unknown key on serve.mqtt
        assert!(
            err(&yaml(
                "    connection: { url: mqtt://127.0.0.1, client_id: c1 }\n    request_topic: t\n    bogus: 1\n"
            ))
            .contains("bogus")
        );
        // Literal `password` on connection (and unknown key on connection / tls)
        assert!(
            err(&yaml(
                "    connection: { url: mqtt://127.0.0.1, client_id: c1, password: secret }\n    request_topic: t\n"
            ))
            .contains("password")
        );
        assert!(
            err(&yaml(
                "    connection: { url: mqtts://broker.local, client_id: c1, tls: { key: /tmp/k.pem } }\n    request_topic: t\n"
            ))
            .contains("key")
        );
        // `${secret:}` and `${secret:NAME}` rejected in serve.mqtt
        for bad in ["${secret:}", "${secret:MQTT_PW}"] {
            let e = err(&yaml(&format!(
                "    connection: {{ url: mqtts://broker.local, client_id: c1, password_secret: \"{bad}\" }}\n    request_topic: t\n"
            )));
            assert!(
                e.contains("serve.mqtt") && e.contains("${secret:"),
                "{bad} -> {e}"
            );
        }
        let e = err(&yaml(
            "    connection: { url: mqtts://broker.local, client_id: c1, tls: { cert: /tmp/c.pem, key_secret: \"${secret:KEY}\" } }\n    request_topic: t\n",
        ));
        assert!(e.contains("serve.mqtt") && e.contains("${secret:"), "{e}");
    }

    #[test]
    fn serve_mqtt_interpolates_env() {
        let env = |k: &str| match k {
            "BROKER" => Some("broker.local".to_owned()),
            "CID" => Some("edge-99".to_owned()),
            "USER" => Some("svc".to_owned()),
            "PW_NAME" => Some("MQTT_PW".to_owned()),
            "TLS_DIR" => Some("/etc/mqtt".to_owned()),
            "KEY_NAME" => Some("MQTT_KEY".to_owned()),
            "SITE" => Some("plant1".to_owned()),
            _ => None,
        };
        let src = r#"
version: 1
name: p
blocks: {}
serve:
  package: a.b
  transport: mqtt
  mqtt:
    connection:
      url: "mqtts://${env:BROKER}:8883"
      client_id: "${env:CID}"
      username: "${env:USER}"
      password_secret: "${env:PW_NAME}"
      tls:
        ca: "${env:TLS_DIR}/ca.pem"
        cert: "${env:TLS_DIR}/client.pem"
        key_secret: "${env:KEY_NAME}"
    request_topic: "${env:SITE}/sensors/+"
    response_topic: "${env:SITE}/pred/{topic.2}"
    error_topic: "${env:SITE}/err/{topic.2}"
    drift_topic: "${env:SITE}/drift"
"#;
        let c = PipelineConfig::from_yaml_str(src, "t.yaml", &env).unwrap();
        let m = c.serve.unwrap().mqtt.unwrap();
        assert_eq!(m.connection.url, "mqtts://broker.local:8883");
        assert_eq!(m.connection.client_id, "edge-99");
        assert_eq!(m.connection.username.as_deref(), Some("svc"));
        assert_eq!(m.connection.password_secret.as_deref(), Some("MQTT_PW"));
        let tls = m.connection.tls.unwrap();
        assert_eq!(tls.ca, Some(PathBuf::from("/etc/mqtt/ca.pem")));
        assert_eq!(tls.cert, Some(PathBuf::from("/etc/mqtt/client.pem")));
        assert_eq!(tls.key_secret.as_deref(), Some("MQTT_KEY"));
        assert_eq!(m.request_topic, "plant1/sensors/+");
        assert_eq!(m.response_topic.as_deref(), Some("plant1/pred/{topic.2}"));
        assert_eq!(m.error_topic.as_deref(), Some("plant1/err/{topic.2}"));
        assert_eq!(m.drift_topic.as_deref(), Some("plant1/drift"));

        let missing = err(src);
        assert!(
            missing.contains("t.yaml: serve.mqtt:") && missing.contains("BROKER"),
            "{missing}"
        );
    }
}

#[cfg(all(test, feature = "schema"))]
mod schema_tests {
    #[test]
    fn schema_is_valid_object() {
        let s = super::pipeline_config_json_schema();
        assert!(s.is_object());
        assert_eq!(s["type"], "object");
        assert!(s["properties"]["blocks"].is_object());
        assert!(s["$defs"]["BlockConfig"]["properties"]["use"]["type"] == "string");
        assert!(s["$defs"]["LineageConfig"]["anyOf"].is_array());
        let req: Vec<_> = s["required"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        for k in ["version", "name", "blocks"] {
            assert!(req.contains(&k), "{req:?}");
        }
        assert_eq!(s["additionalProperties"], false);
        for k in ["build", "inference"] {
            let port = &s["properties"][k]["additionalProperties"]["additionalProperties"];
            assert_eq!(port["type"], "string", "{k}");
            assert!(!req.contains(&k));
        }
        assert!(s["properties"].get("resolved_with").is_none());
    }
}
