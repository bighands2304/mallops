//! Shared MQTT 5 connection configuration, validation, TLS setup and test broker (#36, ADR-0009 D4).
//!
//! Used by `std/ingest.mqtt` and `std/storage.mqtt` (behind `_mqtt`). Secrets are referenced by
//! name (`password_secret`, `tls.key_secret`) and resolved through [`Context::secret`]; literal
//! `password` keys and `${secret:...}` strings are rejected.

use std::net::{IpAddr, Ipv6Addr};
use std::path::PathBuf;
use std::sync::Arc;

use mallops_core::{Context, Error};
use rumqttc::{BrokerSessionResumePolicy, MqttOptions, TlsConfiguration, Transport};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
use serde::{Deserialize, Serialize};

const DEFAULT_MQTT_PORT: u16 = 1883;
const DEFAULT_MQTTS_PORT: u16 = 8883;
const DEFAULT_KEEP_ALIVE_SECS: u16 = 30;
const DEFAULT_SESSION_EXPIRY_SECS: u32 = 86_400; // 1 day

const fn default_keep_alive_secs() -> u16 {
    DEFAULT_KEEP_ALIVE_SECS
}

const fn default_session_expiry_secs() -> u32 {
    DEFAULT_SESSION_EXPIRY_SECS
}

/// Shared MQTT 5 broker connection settings (`with:` fields of MQTT blocks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct Connection {
    /// Broker URL: `mqtt://host[:1883]` or `mqtts://host[:8883]`.
    pub(crate) url: String,
    /// Fixed MQTT client identifier (required, non-empty; persistent sessions rely on it).
    pub(crate) client_id: String,
    /// Keep-alive ping interval in seconds (default 30; must be > 0).
    #[serde(default = "default_keep_alive_secs")]
    pub(crate) keep_alive_secs: u16,
    /// MQTT 5 session expiry interval in seconds for persistent sessions (default 86400; must be > 0).
    #[serde(default = "default_session_expiry_secs")]
    pub(crate) session_expiry_secs: u32,
    /// Optional MQTT username.
    #[serde(default)]
    pub(crate) username: Option<String>,
    /// Name of the secret holding the MQTT password, resolved through `ctx.secret()`.
    #[serde(default)]
    pub(crate) password_secret: Option<String>,
    /// Optional TLS settings (`mqtts://` only).
    #[serde(default)]
    pub(crate) tls: Option<TlsConfig>,
}

/// Optional TLS settings for an `mqtts://` connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct TlsConfig {
    /// Path to a PEM CA certificate bundle; when omitted, platform root certificates are used.
    #[serde(default)]
    pub(crate) ca: Option<PathBuf>,
    /// Path to a PEM client certificate chain for mTLS (requires `key_secret`).
    #[serde(default)]
    pub(crate) cert: Option<PathBuf>,
    /// Name of the secret holding the PEM client private key for mTLS (requires `cert`).
    #[serde(default)]
    pub(crate) key_secret: Option<String>,
}

/// Validated broker endpoint parsed from [`Connection::url`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub(crate) tls: bool,
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl Connection {
    /// Static validation of the connection settings; performs no network or filesystem I/O and
    /// does not resolve secrets.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if any field is invalid, `${secret:...}` appears in the configuration,
    /// `tls` is configured with plaintext `mqtt://`, or `tls.cert` and `tls.key_secret` are not
    /// paired. Error messages never echo `url`.
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if crate::has_secret_ref(self) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in MQTT config; use `password_secret` / `tls.key_secret` with the secret name".into(),
            ));
        }
        let endpoint = parse_url(&self.url)?;
        if self.client_id.trim().is_empty() {
            return Err(Error::Config("`client_id` must not be empty".into()));
        }
        if self.keep_alive_secs == 0 {
            return Err(Error::Config(
                "`keep_alive_secs` must be greater than 0".into(),
            ));
        }
        if self.session_expiry_secs == 0 {
            return Err(Error::Config(
                "`session_expiry_secs` must be greater than 0".into(),
            ));
        }
        if let Some(name) = &self.password_secret
            && name.is_empty()
        {
            return Err(Error::Config("`password_secret` must not be empty".into()));
        }
        if let Some(tls) = &self.tls {
            if !endpoint.tls {
                return Err(Error::Config(
                    "`tls` is only allowed with an `mqtts://` url".into(),
                ));
            }
            if tls.cert.is_some() != tls.key_secret.is_some() {
                return Err(Error::Config(
                    "`tls.cert` and `tls.key_secret` must be set together or neither".into(),
                ));
            }
            if tls.ca.as_ref().is_some_and(|p| p.as_os_str().is_empty()) {
                return Err(Error::Config("`tls.ca` must not be empty".into()));
            }
            if tls.cert.as_ref().is_some_and(|p| p.as_os_str().is_empty()) {
                return Err(Error::Config("`tls.cert` must not be empty".into()));
            }
            if let Some(name) = &tls.key_secret
                && name.is_empty()
            {
                return Err(Error::Config("`tls.key_secret` must not be empty".into()));
            }
        }
        Ok(())
    }

    /// Builds MQTT 5 [`MqttOptions`] from this connection, resolving secrets via `ctx` and
    /// loading TLS material when using `mqtts://`.
    ///
    /// When `persistent` is `true`, sets `clean_start(false)`, `session_expiry_interval` to
    /// `session_expiry_secs`, and [`BrokerSessionResumePolicy::AllowBrokerOnly`] so a fresh
    /// pipeline run can resume the broker-retained session. When `persistent` is `false`, starts
    /// a clean session with no broker-side session retention.
    ///
    /// Emits one `tracing::warn!` when connecting over plaintext `mqtt://` to a non-loopback host.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if validation fails or TLS material cannot be read/parsed;
    /// [`Error::Secret`] if a referenced secret cannot be resolved. Secret values never appear in
    /// errors or logs.
    pub(crate) fn options(&self, ctx: &Context, persistent: bool) -> Result<MqttOptions, Error> {
        self.validate()?;
        let endpoint = parse_url(&self.url)?;

        if warns_plaintext(&endpoint) {
            tracing::warn!(
                host = %endpoint.host,
                port = endpoint.port,
                "connecting to MQTT broker over plaintext mqtt:// on a non-loopback host; prefer mqtts://"
            );
        }

        let mut opts = MqttOptions::new(
            self.client_id.clone(),
            (endpoint.host.as_str(), endpoint.port),
        );
        opts.set_keep_alive(self.keep_alive_secs);

        if persistent {
            opts.set_clean_start(false);
            opts.set_session_expiry_interval(Some(self.session_expiry_secs));
            opts.set_broker_session_resume_policy(BrokerSessionResumePolicy::AllowBrokerOnly);
        } else {
            opts.set_clean_start(true);
            opts.set_session_expiry_interval(None);
        }

        match (&self.username, &self.password_secret) {
            (Some(user), Some(secret_name)) => {
                let password = ctx.secret(secret_name)?;
                opts.set_credentials(user.clone(), password.expose().as_bytes().to_vec());
            }
            (Some(user), None) => {
                opts.set_username(user.clone());
            }
            (None, Some(secret_name)) => {
                let password = ctx.secret(secret_name)?;
                opts.set_password(password.expose().as_bytes().to_vec());
            }
            (None, None) => {}
        }

        if endpoint.tls {
            let tls_cfg = build_tls(self.tls.as_ref(), ctx)?;
            opts.set_transport(Transport::tls_with_config(tls_cfg));
        }

        Ok(opts)
    }
}

/// Parses an `mqtt://` or `mqtts://` broker URL without echoing it in errors.
pub(crate) fn parse_url(url: &str) -> Result<Endpoint, Error> {
    let bad = |msg: &str| Error::Config(format!("invalid MQTT `url`: {msg}"));
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| bad("must start with `mqtt://` or `mqtts://`"))?;
    let (tls, default_port) = match scheme {
        "mqtt" => (false, DEFAULT_MQTT_PORT),
        "mqtts" => (true, DEFAULT_MQTTS_PORT),
        _ => return Err(bad("scheme must be `mqtt` or `mqtts`")),
    };
    if rest.is_empty() {
        return Err(bad("missing host"));
    }
    if rest
        .chars()
        .any(|c| c.is_ascii_control() || c.is_whitespace() || matches!(c, '@' | '/' | '?' | '#'))
    {
        return Err(bad(
            "must contain only host and optional port (no userinfo, path, query or fragment)",
        ));
    }

    let (host, port_str) = if let Some(after_open) = rest.strip_prefix('[') {
        let (addr, tail) = after_open
            .split_once(']')
            .ok_or_else(|| bad("unterminated IPv6 host"))?;
        addr.parse::<Ipv6Addr>()
            .map_err(|_| bad("invalid IPv6 host"))?;
        let port_str = match tail {
            "" => None,
            s => Some(
                s.strip_prefix(':')
                    .ok_or_else(|| bad("unexpected characters after host"))?,
            ),
        };
        (addr, port_str)
    } else if let Some((h, p)) = rest.split_once(':') {
        (h, Some(p))
    } else {
        (rest, None)
    };

    if host.is_empty() {
        return Err(bad("missing host"));
    }
    let port = match port_str {
        None => default_port,
        Some(p) => match p.parse::<u16>() {
            Ok(n) if n > 0 => n,
            _ => return Err(bad("invalid port")),
        },
    };

    Ok(Endpoint {
        tls,
        host: host.to_owned(),
        port,
    })
}

/// Whether `host` is a loopback address (`localhost`, `127.0.0.0/8`, `::1`).
pub(crate) fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Whether connecting to `endpoint` should emit a plaintext warning (`mqtt://` to non-loopback).
pub(crate) fn warns_plaintext(endpoint: &Endpoint) -> bool {
    !endpoint.tls && !is_loopback(&endpoint.host)
}

/// Builds the rustls [`TlsConfiguration`] (ring provider) from optional `tls` settings.
fn build_tls(tls: Option<&TlsConfig>, ctx: &Context) -> Result<TlsConfiguration, Error> {
    crate::install_tls();

    let client_auth = match tls.and_then(|t| t.cert.as_ref().zip(t.key_secret.as_ref())) {
        Some((cert_path, key_secret)) => {
            let cert_pem = std::fs::read(cert_path).map_err(|e| {
                Error::Config(format!(
                    "cannot read `tls.cert` ({}): {e}",
                    cert_path.display()
                ))
            })?;
            let certs = parse_certs(&cert_pem, "tls.cert")?;
            let key_secret_val = ctx.secret(key_secret)?;
            let key = parse_private_key(key_secret_val.expose().as_bytes())?;
            Some((certs, key))
        }
        None => None,
    };

    if let Some(ca_path) = tls.and_then(|t| t.ca.as_ref()) {
        let ca_pem = std::fs::read(ca_path).map_err(|e| {
            Error::Config(format!("cannot read `tls.ca` ({}): {e}", ca_path.display()))
        })?;
        let ca_certs = parse_certs(&ca_pem, "tls.ca")?;
        let mut roots = RootCertStore::empty();
        let (added, _) = roots.add_parsable_certificates(ca_certs);
        if added == 0 {
            return Err(Error::Config(
                "`tls.ca` contains no valid CA certificates".into(),
            ));
        }
        let builder = ClientConfig::builder().with_root_certificates(roots);
        let cfg = match client_auth {
            Some((certs, key)) => builder
                .with_client_auth_cert(certs, key)
                .map_err(|_| Error::Config("invalid `tls.cert` / `tls.key_secret` pair".into()))?,
            None => builder.with_no_client_auth(),
        };
        return Ok(TlsConfiguration::Rustls(Arc::new(cfg)));
    }

    // No custom CA: use platform root certificates via rumqttc's ring-backed default builder.
    let base = TlsConfiguration::try_default_rustls()
        .map_err(|e| Error::Config(format!("cannot load system root certificates: {e}")))?;
    let Some((certs, key)) = client_auth else {
        return Ok(base);
    };

    let TlsConfiguration::Rustls(base_cfg) = base else {
        return Err(Error::Config(
            "unexpected TLS configuration backend for rustls".into(),
        ));
    };
    let resolver = ClientConfig::builder()
        .with_root_certificates(RootCertStore::empty())
        .with_client_auth_cert(certs, key)
        .map_err(|_| Error::Config("invalid `tls.cert` / `tls.key_secret` pair".into()))?
        .client_auth_cert_resolver;
    let mut cfg = (*base_cfg).clone();
    cfg.client_auth_cert_resolver = resolver;
    Ok(TlsConfiguration::Rustls(Arc::new(cfg)))
}

fn parse_certs(pem: &[u8], field: &str) -> Result<Vec<CertificateDer<'static>>, Error> {
    let certs = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| Error::Config(format!("`{field}` is not valid PEM certificate data")))?;
    if certs.is_empty() {
        return Err(Error::Config(format!(
            "`{field}` contains no PEM certificates"
        )));
    }
    Ok(certs)
}

fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, Error> {
    // Never include the underlying error details in case a parser error echoes input.
    PrivateKeyDer::from_pem_slice(pem)
        .map_err(|_| Error::Config("`tls.key_secret` is not a valid PEM private key".into()))
}

/// In-process `rumqttd` MQTT 5 broker for unit tests (shared by `mqtt`, `ingest.mqtt`,
/// `storage.mqtt`).
#[cfg(test)]
pub(crate) mod test_broker {
    use std::collections::HashMap;
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use rumqttd::{Broker, Config, ConnectionSettings, RouterConfig, ServerSettings};

    /// Starts an in-process MQTT 5 broker listening on a free loopback port and returns the port.
    ///
    /// The broker runs on a detached background thread until the test process exits.
    pub(crate) fn start() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback port");
        let addr = listener.local_addr().expect("local_addr");
        drop(listener);

        let mut v5 = HashMap::new();
        v5.insert(
            "v5.1".to_owned(),
            ServerSettings {
                name: format!("test-v5-{}", addr.port()),
                listen: addr,
                tls: None,
                next_connection_delay_ms: 1,
                connections: ConnectionSettings {
                    connection_timeout_ms: 5_000,
                    max_payload_size: 262_144,
                    max_inflight_count: 200,
                    auth: None,
                    external_auth: None,
                    dynamic_filters: true,
                },
            },
        );

        let config = Config {
            id: 0,
            router: RouterConfig {
                max_connections: 100,
                max_outgoing_packet_count: 200,
                max_segment_size: 1_048_576,
                max_segment_count: 10,
                ..RouterConfig::default()
            },
            v5: Some(v5),
            ..Config::default()
        };

        let mut broker = Broker::new(config);
        std::thread::spawn(move || {
            let _ = broker.start();
        });

        wait_ready(addr);
        addr.port()
    }

    fn wait_ready(addr: SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("in-process rumqttd broker did not start listening on {addr} in time");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use mallops_core::{CancelSource, Context, MemorySecretProvider, MemoryStore, RunId};
    use rumqttc::mqttbytes::QoS;
    use rumqttc::mqttbytes::v5::{ConnectReturnCode, Packet};
    use rumqttc::{AckMode, AsyncClient, ConnectAuth, Event, PublishOptions};

    use super::*;

    fn test_ctx(secrets: MemorySecretProvider) -> (Context, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::new(
            RunId::new(),
            dir.path().to_path_buf(),
            Arc::new(MemoryStore::new()),
            serde_json::json!({}),
            CancelSource::new().token(),
            Arc::new(secrets),
        );
        (ctx, dir)
    }

    fn conn_json(v: serde_json::Value) -> Result<Connection, Error> {
        if crate::has_secret_ref(&v) {
            return Err(Error::Config("`${secret:...}` is not supported".into()));
        }
        serde_json::from_value(v).map_err(|e| Error::Config(e.to_string()))
    }

    #[test]
    fn mqtt_url_schemes_and_default_ports() {
        assert_eq!(
            parse_url("mqtt://broker.local").unwrap(),
            Endpoint {
                tls: false,
                host: "broker.local".into(),
                port: 1883,
            }
        );
        assert_eq!(
            parse_url("mqtts://broker.local").unwrap(),
            Endpoint {
                tls: true,
                host: "broker.local".into(),
                port: 8883,
            }
        );
        assert_eq!(
            parse_url("mqtt://127.0.0.1:1884").unwrap(),
            Endpoint {
                tls: false,
                host: "127.0.0.1".into(),
                port: 1884,
            }
        );
        assert_eq!(
            parse_url("mqtts://[::1]:8884").unwrap(),
            Endpoint {
                tls: true,
                host: "::1".into(),
                port: 8884,
            }
        );
        assert_eq!(
            parse_url("mqtt://mqtt_broker:1883").unwrap(),
            Endpoint {
                tls: false,
                host: "mqtt_broker".into(),
                port: 1883,
            }
        );
        assert_eq!(
            parse_url("mqtt://[::1]").unwrap(),
            Endpoint {
                tls: false,
                host: "::1".into(),
                port: 1883,
            }
        );

        for bad in [
            "http://broker.local:1883",
            "tcp://broker.local:1883",
            "ws://broker.local:8080",
            "broker.local:1883",
            "mqtt://",
            "mqtt://:1883",
            "mqtt://broker.local:0",
            "mqtt://broker.local:99999",
            "mqtt://user:secretpw@broker.local:1883",
            "mqtt://broker.local:1883/path",
            "mqtt://broker.local?a=1",
            "mqtt://broker.local#frag",
            "mqtt://bad host",
            "mqtt://[::1",
        ] {
            let err = parse_url(bad).unwrap_err();
            let msg = err.to_string();
            assert!(matches!(err, Error::Config(_)), "{bad} -> {err}");
            assert!(!msg.contains("secretpw"), "URL leaked in error: {msg}");
        }
    }

    #[test]
    fn mqtt_missing_or_empty_client_id_rejected() {
        let missing = conn_json(serde_json::json!({ "url": "mqtt://127.0.0.1" }));
        assert!(matches!(missing, Err(Error::Config(_))));

        for id in ["", "   "] {
            let c: Connection = serde_json::from_value(serde_json::json!({
                "url": "mqtt://127.0.0.1",
                "client_id": id,
            }))
            .unwrap();
            let err = c.validate().unwrap_err();
            assert!(
                matches!(err, Error::Config(ref m) if m.contains("client_id")),
                "{err}"
            );
        }
    }

    #[test]
    fn mqtt_defaults_and_zero_intervals_rejected() {
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtt://127.0.0.1",
            "client_id": "edge-01",
        }))
        .unwrap();
        assert_eq!(c.keep_alive_secs, 30);
        assert_eq!(c.session_expiry_secs, 86_400);
        c.validate().unwrap();

        let mut zero_ka = c.clone();
        zero_ka.keep_alive_secs = 0;
        assert!(matches!(zero_ka.validate(), Err(Error::Config(_))));

        let mut zero_exp = c;
        zero_exp.session_expiry_secs = 0;
        assert!(matches!(zero_exp.validate(), Err(Error::Config(_))));
    }

    #[test]
    fn mqtt_tls_rules() {
        // tls with plaintext mqtt:// rejected
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtt://127.0.0.1",
            "client_id": "c1",
            "tls": { "ca": "/tmp/ca.pem" },
        }))
        .unwrap();
        assert!(matches!(c.validate(), Err(Error::Config(_))));

        // cert without key_secret rejected
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "cert": "/tmp/client.pem" },
        }))
        .unwrap();
        assert!(matches!(c.validate(), Err(Error::Config(_))));

        // key_secret without cert rejected
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "key_secret": "CLIENT_KEY" },
        }))
        .unwrap();
        assert!(matches!(c.validate(), Err(Error::Config(_))));

        // empty key_secret rejected
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "cert": "/tmp/client.pem", "key_secret": "" },
        }))
        .unwrap();
        assert!(matches!(c.validate(), Err(Error::Config(_))));

        // valid combinations on mqtts://
        for tls in [
            serde_json::json!({}),
            serde_json::json!({ "ca": "/tmp/ca.pem" }),
            serde_json::json!({ "cert": "/tmp/c.pem", "key_secret": "K" }),
            serde_json::json!({ "ca": "/tmp/ca.pem", "cert": "/tmp/c.pem", "key_secret": "K" }),
        ] {
            let c: Connection = serde_json::from_value(serde_json::json!({
                "url": "mqtts://broker.local",
                "client_id": "c1",
                "tls": tls,
            }))
            .unwrap();
            c.validate().unwrap();
        }
    }

    #[test]
    fn mqtt_secret_ref_and_unknown_keys_rejected() {
        // Literal `password` key rejected by deny_unknown_fields
        let literal = serde_json::from_value::<Connection>(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "password": "my-secret-password",
        }));
        assert!(literal.is_err());

        // Unknown field inside tls rejected
        let unknown_tls = serde_json::from_value::<Connection>(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "key": "/tmp/key.pem" },
        }));
        assert!(unknown_tls.is_err());

        // `${secret:...}` rejected in Connection::validate even if deserialized directly
        let ref_in_pw: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "password_secret": "${secret:MQTT_PW}",
        }))
        .unwrap();
        let err = ref_in_pw.validate().unwrap_err();
        assert!(
            matches!(err, Error::Config(ref m) if m.contains("${secret:")),
            "{err}"
        );

        let ref_in_key: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "cert": "/tmp/c.pem", "key_secret": "${secret:KEY}" },
        }))
        .unwrap();
        assert!(matches!(ref_in_key.validate(), Err(Error::Config(_))));
    }

    #[test]
    fn mqtt_plaintext_warning_predicate() {
        for loopback in [
            "mqtt://localhost",
            "mqtt://LOCALHOST:1883",
            "mqtt://127.0.0.1",
            "mqtt://127.0.0.2:1884",
            "mqtt://[::1]",
        ] {
            let ep = parse_url(loopback).unwrap();
            assert!(!warns_plaintext(&ep), "should not warn for {loopback}");
        }

        for remote in ["mqtt://broker.local", "mqtt://10.0.0.5:1883"] {
            let ep = parse_url(remote).unwrap();
            assert!(warns_plaintext(&ep), "should warn for {remote}");
        }

        let secure = parse_url("mqtts://broker.local").unwrap();
        assert!(!warns_plaintext(&secure));
    }

    #[test]
    fn mqtt_plaintext_non_loopback_emits_warning_log() {
        use std::sync::Mutex;

        struct SharedBuf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let (ctx, _dir) = test_ctx(MemorySecretProvider::default());
        let capture = |url: &str| {
            let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
            let writer = Arc::clone(&logs);
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || SharedBuf(Arc::clone(&writer)))
                .finish();
            let _guard = tracing::subscriber::set_default(subscriber);
            let c: Connection = serde_json::from_value(serde_json::json!({
                "url": url,
                "client_id": "warn-test",
            }))
            .unwrap();
            c.options(&ctx, false).unwrap();
            drop(_guard);
            String::from_utf8(logs.lock().unwrap().clone()).unwrap()
        };

        let remote_log = capture("mqtt://broker.local:1883");
        assert!(
            remote_log.contains("WARN") && remote_log.contains("plaintext mqtt://"),
            "expected plaintext warning for remote mqtt://, got: {remote_log}"
        );
        assert!(
            capture("mqtt://127.0.0.1:1883").is_empty(),
            "loopback mqtt:// should not warn"
        );
        assert!(
            capture("mqtts://broker.local:8883").is_empty(),
            "mqtts:// should not warn"
        );
    }

    #[test]
    fn mqtt_options_resolves_secrets_and_reports_missing() {
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtt://127.0.0.1:1883",
            "client_id": "c1",
            "username": "alice",
            "password_secret": "MQTT_PASS",
        }))
        .unwrap();

        let (empty_ctx, _d1) = test_ctx(MemorySecretProvider::default());
        let err = c.options(&empty_ctx, true).unwrap_err();
        assert!(matches!(err, Error::Secret(_)), "{err}");

        let (ctx, _d2) =
            test_ctx(MemorySecretProvider::default().with_secret("MQTT_PASS", "s3cr3t"));
        let persistent = c.options(&ctx, true).unwrap();
        assert!(!persistent.clean_start());
        assert_eq!(persistent.session_expiry_interval(), Some(86_400));
        assert_eq!(
            persistent.broker_session_resume_policy(),
            BrokerSessionResumePolicy::AllowBrokerOnly
        );
        assert_eq!(persistent.keep_alive(), Duration::from_secs(30));
        match persistent.auth() {
            ConnectAuth::UsernamePassword { username, password } => {
                assert_eq!(username, "alice");
                assert_eq!(password.as_ref(), b"s3cr3t");
            }
            other => panic!("unexpected auth: {other:?}"),
        }

        let clean = c.options(&ctx, false).unwrap();
        assert!(clean.clean_start());
        assert_eq!(clean.session_expiry_interval(), None);

        // Username-only and password-only auth combinations.
        let user_only: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtt://127.0.0.1:1883",
            "client_id": "c1",
            "username": "alice",
        }))
        .unwrap();
        assert!(matches!(
            user_only.options(&ctx, false).unwrap().auth(),
            ConnectAuth::Username { username } if username == "alice"
        ));

        let pw_only: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtt://127.0.0.1:1883",
            "client_id": "c1",
            "password_secret": "MQTT_PASS",
        }))
        .unwrap();
        assert!(matches!(
            pw_only.options(&ctx, false).unwrap().auth(),
            ConnectAuth::Password { password } if password.as_ref() == b"s3cr3t"
        ));
    }

    #[test]
    fn mqtt_tls_options_errors_and_secret_redaction() {
        let dir = tempfile::tempdir().unwrap();
        let bad_pem = dir.path().join("bad.pem");
        std::fs::write(&bad_pem, b"not a pem").unwrap();

        // Missing CA file
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "ca": dir.path().join("missing.pem") },
        }))
        .unwrap();
        let (ctx, _d) = test_ctx(MemorySecretProvider::default());
        assert!(matches!(c.options(&ctx, false), Err(Error::Config(_))));

        // Invalid PEM in CA file
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "ca": bad_pem },
        }))
        .unwrap();
        assert!(matches!(c.options(&ctx, false), Err(Error::Config(_))));

        // Missing key_secret -> Error::Secret (provide a structurally valid PEM cert block so
        // parsing proceeds to secret resolution).
        let cert_pem = dir.path().join("cert.pem");
        // Minimal structurally valid PEM block (DER bytes of an empty sequence) to reach secret lookup.
        std::fs::write(
            &cert_pem,
            b"-----BEGIN CERTIFICATE-----\nMAA=\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
            "tls": { "cert": &cert_pem, "key_secret": "CLIENT_KEY" },
        }))
        .unwrap();
        assert!(matches!(c.options(&ctx, false), Err(Error::Secret(_))));

        // Invalid key secret value must never leak into the error message.
        let secret_marker = "SUPER_SECRET_PRIVATE_KEY_VALUE_12345";
        let (ctx_with_bad_key, _d2) =
            test_ctx(MemorySecretProvider::default().with_secret("CLIENT_KEY", secret_marker));
        let err = c.options(&ctx_with_bad_key, false).unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, Error::Config(_)), "{msg}");
        assert!(
            !msg.contains(secret_marker),
            "secret leaked in error message: {msg}"
        );

        // Plain mqtts:// without custom tls uses system root certificates + ring provider.
        let native_tls: Connection = serde_json::from_value(serde_json::json!({
            "url": "mqtts://broker.local",
            "client_id": "c1",
        }))
        .unwrap();
        let opts = native_tls.options(&ctx, false).unwrap();
        assert!(matches!(opts.transport(), Transport::Tls(_)));
    }

    #[cfg(feature = "schema")]
    #[test]
    fn mqtt_connection_schema_inlines_and_forbids_unknown_fields() {
        let s = crate::schema_of::<Connection>();
        assert!(s.get("title").is_none(), "{s}");
        assert!(!s.to_string().contains("$ref"), "{s}");
        assert_eq!(s["additionalProperties"], false);
        assert_eq!(s["required"], serde_json::json!(["url", "client_id"]));
        let tls = &s["properties"]["tls"];
        let tls_forbids_unknown = tls["additionalProperties"] == false
            || tls["anyOf"]
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v["additionalProperties"] == false));
        assert!(tls_forbids_unknown, "{s}");
    }

    #[tokio::test]
    async fn mqtt_connects_to_in_process_broker_and_gets_connack() {
        let port = test_broker::start();
        let c: Connection = serde_json::from_value(serde_json::json!({
            "url": format!("mqtt://127.0.0.1:{port}"),
            "client_id": "connack-test",
        }))
        .unwrap();
        let (ctx, _dir) = test_ctx(MemorySecretProvider::default());
        let opts = c.options(&ctx, false).unwrap();
        let (client, mut eventloop) = AsyncClient::builder(opts).capacity(10).build();

        let event = tokio::time::timeout(Duration::from_secs(5), eventloop.poll())
            .await
            .expect("poll timed out")
            .expect("broker connection failed");
        match event {
            Event::Incoming(Packet::ConnAck(ack)) => {
                assert_eq!(ack.code, ConnectReturnCode::Success);
                assert!(!ack.session_present);
            }
            other => panic!("expected ConnAck, got {other:?}"),
        }
        let _ = client.disconnect().await;
    }

    #[tokio::test]
    async fn mqtt_v5_persistent_session_delivers_offline_qos1_messages() {
        let port = test_broker::start();
        let (ctx, _dir) = test_ctx(MemorySecretProvider::default());
        let sub_conn: Connection = serde_json::from_value(serde_json::json!({
            "url": format!("mqtt://127.0.0.1:{port}"),
            "client_id": "persist-sub-1",
        }))
        .unwrap();

        // 1. Subscribe with persistent session and disconnect cleanly.
        {
            let opts = sub_conn.options(&ctx, true).unwrap();
            let (client, mut el) = AsyncClient::builder(opts).capacity(10).build();
            client
                .subscribe("sensors/+", QoS::AtLeastOnce)
                .await
                .unwrap();

            let mut got_suback = false;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while !got_suback {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("suback timeout")
                    .expect("poll error");
                if matches!(ev, Event::Incoming(Packet::SubAck(_))) {
                    got_suback = true;
                }
            }
            client.disconnect().await.unwrap();
            // Drain outgoing disconnect so the broker processes disconnection before offline publish.
            let _ = tokio::time::timeout(Duration::from_millis(500), async {
                while let Ok(ev) = el.poll().await {
                    if matches!(ev, Event::Outgoing(rumqttc::Outgoing::Disconnect)) {
                        break;
                    }
                }
            })
            .await;
        }

        // Small pause to let the router move the disconnected session to the graveyard.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // 2. Publish 2 QoS 1 messages while the subscriber is offline.
        {
            let pub_conn: Connection = serde_json::from_value(serde_json::json!({
                "url": format!("mqtt://127.0.0.1:{port}"),
                "client_id": "persist-pub-1",
            }))
            .unwrap();
            let opts = pub_conn.options(&ctx, false).unwrap();
            let (pub_client, mut pub_el) = AsyncClient::builder(opts).capacity(10).build();
            for payload in ["offline-1", "offline-2"] {
                pub_client
                    .publish(
                        "sensors/a",
                        payload.as_bytes().to_vec(),
                        PublishOptions::new(QoS::AtLeastOnce),
                    )
                    .await
                    .unwrap();
            }
            let mut acks = 0;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while acks < 2 {
                let ev = tokio::time::timeout_at(deadline, pub_el.poll())
                    .await
                    .expect("puback timeout")
                    .expect("pub poll error");
                if matches!(ev, Event::Incoming(Packet::PubAck(_))) {
                    acks += 1;
                }
            }
            let _ = pub_client.disconnect().await;
        }

        // 3. Reconnect with a fresh client/eventloop using the same client_id (persistent=true).
        {
            let opts = sub_conn.options(&ctx, true).unwrap();
            let (client, mut el) = AsyncClient::builder(opts).capacity(10).build();

            let mut session_present = false;
            let mut received = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while received.len() < 2 {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("offline receive timeout")
                    .expect("reconnect poll error");
                match ev {
                    Event::Incoming(Packet::ConnAck(ack)) => {
                        session_present = ack.session_present;
                    }
                    Event::Incoming(Packet::Publish(p)) => {
                        received.push(String::from_utf8(p.payload.to_vec()).unwrap());
                    }
                    _ => {}
                }
            }
            assert!(session_present, "expected broker to resume session");
            assert_eq!(received, vec!["offline-1", "offline-2"]);
            let _ = client.disconnect().await;
        }
    }

    #[tokio::test]
    async fn mqtt_v5_manual_ack_redelivers_unacked_qos1_on_reconnect() {
        let port = test_broker::start();
        let (ctx, _dir) = test_ctx(MemorySecretProvider::default());
        let sub_conn: Connection = serde_json::from_value(serde_json::json!({
            "url": format!("mqtt://127.0.0.1:{port}"),
            "client_id": "manual-ack-sub",
        }))
        .unwrap();

        // 1. Connect with Manual ack mode, subscribe, publish a QoS 1 message, receive WITHOUT acking, drop.
        {
            let mut opts = sub_conn.options(&ctx, true).unwrap();
            opts.set_ack_mode(AckMode::Manual);
            let (client, mut el) = AsyncClient::builder(opts).capacity(10).build();
            client
                .subscribe("unacked/+", QoS::AtLeastOnce)
                .await
                .unwrap();

            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("suback timeout")
                    .expect("poll error");
                if matches!(ev, Event::Incoming(Packet::SubAck(_))) {
                    break;
                }
            }

            // Publish from another client
            let pub_conn: Connection = serde_json::from_value(serde_json::json!({
                "url": format!("mqtt://127.0.0.1:{port}"),
                "client_id": "manual-ack-pub",
            }))
            .unwrap();
            let (pub_client, mut pub_el) =
                AsyncClient::builder(pub_conn.options(&ctx, false).unwrap())
                    .capacity(10)
                    .build();
            pub_client
                .publish(
                    "unacked/1",
                    b"must-redeliver".to_vec(),
                    PublishOptions::new(QoS::AtLeastOnce),
                )
                .await
                .unwrap();
            let pub_handle = tokio::spawn(async move {
                while let Ok(ev) = pub_el.poll().await {
                    if matches!(ev, Event::Incoming(Packet::PubAck(_))) {
                        break;
                    }
                }
                let _ = pub_client.disconnect().await;
            });

            // Receive the message on subscriber, deliberately DO NOT ack, then drop connection.
            let mut got = None;
            while got.is_none() {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("first receive timeout")
                    .expect("poll error");
                if let Event::Incoming(Packet::Publish(p)) = ev {
                    got = Some(p.payload.to_vec());
                }
            }
            assert_eq!(got.unwrap(), b"must-redeliver");
            pub_handle.await.unwrap();
            // Drop without acking (simulates cancelled run before block return).
            drop(client);
            drop(el);
        }

        tokio::time::sleep(Duration::from_millis(100)).await;

        // 2. Reconnect: message MUST be redelivered; now ack it explicitly.
        {
            let mut opts = sub_conn.options(&ctx, true).unwrap();
            opts.set_ack_mode(AckMode::Manual);
            let (client, mut el) = AsyncClient::builder(opts).capacity(10).build();

            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let mut redelivered = None;
            while redelivered.is_none() {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("redelivery timeout")
                    .expect("reconnect poll error");
                if let Event::Incoming(Packet::Publish(p)) = ev {
                    let ack = client.prepare_ack(&p).expect("QoS 1 needs ack");
                    client.manual_ack(ack).await.unwrap();
                    redelivered = Some(p.payload.to_vec());
                }
            }
            assert_eq!(redelivered.unwrap(), b"must-redeliver");

            // Drive the eventloop until PubAck is actually sent on the wire.
            loop {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("puback flush timeout")
                    .expect("poll error");
                if matches!(ev, Event::Outgoing(rumqttc::Outgoing::PubAck(_))) {
                    break;
                }
            }
            client.disconnect().await.unwrap();
            let _ = tokio::time::timeout(Duration::from_millis(500), async {
                while let Ok(ev) = el.poll().await {
                    if matches!(ev, Event::Outgoing(rumqttc::Outgoing::Disconnect)) {
                        break;
                    }
                }
            })
            .await;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;

        // 3. Reconnect a third time: the acked message must NOT be redelivered.
        {
            let mut opts = sub_conn.options(&ctx, true).unwrap();
            opts.set_ack_mode(AckMode::Manual);
            let (client, mut el) = AsyncClient::builder(opts).capacity(10).build();

            let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
            while let Ok(Ok(ev)) = tokio::time::timeout_at(deadline, el.poll()).await {
                if let Event::Incoming(Packet::Publish(p)) = ev {
                    panic!(
                        "acked message was unexpectedly redelivered: {:?}",
                        p.payload
                    );
                }
            }
            let _ = client.disconnect().await;
        }
    }
}
