//! The `server` block: the listeners, their TLS and the limits of the routes.

use std::num::NonZeroUsize;

use serde::Deserialize;

use super::{Secret, written};
use crate::error::ConfigError;
use crate::ignored::Unread;
use crate::scalar::{ByteSize, DelayOrZero, Duration};
use crate::streaming::{Collector, InProcess, Streams};

/// Listener role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    /// Client API (default).
    #[serde(alias = "")]
    Api,
    /// Probes, metrics.
    Ops,
}

/// Listener protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Protocol {
    /// HTTP/1.1.
    Http1,
    /// HTTP/2 cleartext.
    H2c,
    /// HTTP/2 over TLS.
    H2,
}

/// Self-signed certificate hosts.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SelfSigned {
    /// Hosts.
    #[serde(default, deserialize_with = "crate::rules::strict_string_list")]
    pub hosts: Vec<String>,
}

/// TLS of a listener.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Tls {
    /// Self-signed.
    pub self_signed: Option<SelfSigned>,
    /// Certificate file.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub cert_file: Option<String>,
    /// Key file.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub key_file: Option<String>,
    /// `1.2` or `1.3`.
    pub min_version: Option<String>,
    /// Certificate reference.
    pub cert: Option<Secret>,
    /// Key reference.
    pub key: Option<Secret>,
}

/// One listener.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Listener {
    /// TLS.
    pub tls: Option<Tls>,
    /// Name, `^[a-z][a-z0-9-]{0,62}$`.
    #[serde(default, deserialize_with = "crate::rules::strict_string")]
    pub name: String,
    /// Address `host:port`.
    pub address: Option<String>,
    /// Role.
    pub role: Option<Role>,
    /// Protocols.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub protocols: Vec<Protocol>,
    /// Most open connections, 0 or unset for no cap. semaphore has no such key and refuses a file that has it.
    pub max_connections: Option<i64>,
}

/// Shutdown tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Shutdown {
    /// Delay before the hard stop (may be `0`).
    pub drain_delay: Option<DelayOrZero>,
    /// Timeout.
    pub timeout: Option<Duration>,
}

/// pprof settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Pprof {
    /// On the ops listener.
    #[serde(default)]
    pub enabled: bool,
}

/// The `OpenAPI` document and the Swagger UI of the ops listener (semaphore `Swagger`).
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Swagger {
    /// Serve them on the ops listener; never on the api listener.
    #[serde(default)]
    pub enabled: bool,
    /// Where clients reach the main listener.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub public_url: Option<String>,
}

// a refused URL may hold credentials
impl std::fmt::Debug for Swagger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Swagger")
            .field("enabled", &self.enabled)
            .field("public_url", &self.public_url.as_ref().map(|_| "(set)"))
            .finish()
    }
}

/// Ops listener tuning.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Ops {
    /// pprof.
    pub pprof: Option<Pprof>,
    /// The `OpenAPI` document and its page.
    pub swagger: Option<Swagger>,
}

/// Body limit of the evaluation endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct EvaluationEndpoints {
    /// Largest body.
    #[serde(default, deserialize_with = "crate::rules::strict_size")]
    pub max_body_size: Option<ByteSize>,
}

/// Config sync limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ConfigSync {
    /// Shortest time between two syncs asked by clients.
    pub min_interval: Option<Duration>,
}

/// The `server` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Server {
    /// In-process evaluation: read and checked, not served yet.
    #[serde(default)]
    pub in_process_evaluation: InProcess,
    /// The change streams.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub streams: Streams,
    /// Is semaphore's `ofrepEventStream` written, `null` too? It is removed, and refused.
    #[serde(default, deserialize_with = "written")]
    pub(crate) ofrep_event_stream: bool,
    /// Ignored: no such endpoint here.
    #[serde(default)]
    pub validate_flags: Unread,
    /// Limits of a request of the data collector.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub collector: Collector,
    /// Unix socket of the api.
    pub unix_socket_path: Option<String>,
    /// Octal mode of the socket (default `0660`).
    pub unix_socket_mode: Option<String>,
    /// Listeners.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub listeners: Vec<Listener>,
    /// Shutdown.
    pub shutdown: Option<Shutdown>,
    /// Ops.
    pub ops: Option<Ops>,
    /// Evaluation endpoint limits.
    pub evaluation: Option<EvaluationEndpoints>,
    /// Config sync.
    pub config_sync: Option<ConfigSync>,
    /// Let clients move the clock of their evaluation (default true).
    pub allow_context_date_time: Option<bool>,
    /// Send the version headers (default true).
    pub version_header: Option<bool>,
    /// Hide the banner.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub hide_banner: bool,
}

impl Server {
    /// The listener of a role, with its position in the file: the api listener is the one without the role `ops`.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Role};
    ///
    /// let text = "version: 2\nserver: {listeners: [{name: main, address: ':1'}, {name: admin, role: ops, address: ':2'}]}\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// assert_eq!(bootstrap.server.listener(Role::Ops).map(|(index, _)| index), Some(1));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn listener(&self, role: Role) -> Option<(usize, &Listener)> {
        self.listeners
            .iter()
            .enumerate()
            .find(|(_, l)| l.role.unwrap_or(Role::Api) == role)
    }

    /// The address the api is served on: that of its one listener, the default one when no listener names an address;
    /// `None` when there is more than one api listener.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, DEFAULT_API_ADDRESS};
    ///
    /// let text = "version: 2\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// assert_eq!(bootstrap.server.api_address(), Some(DEFAULT_API_ADDRESS));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn api_address(&self) -> Option<&str> {
        let mut api = self
            .listeners
            .iter()
            .filter(|l| l.role.unwrap_or(Role::Api) == Role::Api);
        let first = api.next();
        if api.next().is_some() {
            return None;
        }
        Some(
            first
                .and_then(|l| l.address.as_deref())
                .unwrap_or(crate::DEFAULT_API_ADDRESS),
        )
    }
}

/// The most hosts of `tls.selfSigned.hosts` (`maxSelfSignedHosts`).
const MAX_SELF_SIGNED_HOSTS: usize = 32;

/// The longest DNS name of a certificate (`maxHostNameLength`).
const MAX_HOST_NAME_BYTES: usize = 253;

/// A DNS name of labels of at most 63 letters, digits and hyphens, with an optional wildcard first label (`hostNameRE`).
fn valid_host_name(host: &str) -> bool {
    host.len() <= MAX_HOST_NAME_BYTES && is_dns_name(host.strip_prefix("*.").unwrap_or(host))
}

/// A DNS name of at most 253 bytes, of labels of at most 63 letters, digits and hyphens, none of which starts or ends
/// with a hyphen.
///
/// # Examples
///
/// ```
/// use semaffore_config::is_dns_name;
///
/// assert!(is_dns_name("relay.example.com"));
/// assert!(!is_dns_name("*.example.com"));
/// ```
#[must_use]
pub fn is_dns_name(host: &str) -> bool {
    host.len() <= MAX_HOST_NAME_BYTES
        && !host.is_empty()
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
}

impl Listener {
    /// The most open connections of the listener; `None` for no cap (`maxConnections` unset, null or zero).
    #[must_use]
    pub fn connection_cap(&self) -> Option<NonZeroUsize> {
        self.max_connections
            .and_then(|max| usize::try_from(max).ok())
            .and_then(NonZeroUsize::new)
    }

    /// The TLS settings of the listener, none for one that serves no TLS: `h2` alone asks for TLS with a generated
    /// certificate.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Role};
    ///
    /// let text = "version: 2\nserver: {listeners: [{name: main, address: ':1', protocols: [h2]}]}\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let listener = bootstrap.server.listener(Role::Api).map(|(_, listener)| listener);
    /// assert!(listener.and_then(|l| l.tls_block()).is_some());
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn tls_block(&self) -> Option<Tls> {
        if self.tls.is_none() && !self.protocols.contains(&Protocol::H2) {
            return None;
        }
        Some(self.tls.clone().unwrap_or(Tls {
            self_signed: None,
            cert_file: None,
            key_file: None,
            min_version: None,
            cert: None,
            key: None,
        }))
    }

    /// Whether the certificate of the listener is generated: it names no pair of files and no pair of secrets.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Role};
    ///
    /// let text = "version: 2\nserver: {listeners: [{name: main, address: ':1', protocols: [h2]}]}\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let listener = bootstrap.server.listener(Role::Api).map(|(_, listener)| listener);
    /// assert!(listener.is_some_and(|l| l.generates_certificate()));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn generates_certificate(&self) -> bool {
        self.tls.as_ref().is_none_or(|tls| {
            let file = |f: &Option<String>| f.as_deref().is_some_and(|f| !f.is_empty());
            !(file(&tls.cert_file) && file(&tls.key_file))
                && (tls.cert.is_none() || tls.key.is_none())
        })
    }

    /// The protocols and the `tls` block (`validate_listener_tls.go`): `h2` is TLS (with a generated certificate when the
    /// listener gives none), `h2c` is cleartext and refuses both. Every failure, a load takes the first; never a value.
    pub(super) fn tls_faults(&self, base: &str) -> Vec<ConfigError> {
        let mut found = Vec::new();
        let with_h2 = self.protocols.contains(&Protocol::H2);
        for (index, proto) in self.protocols.iter().enumerate() {
            let path = format!("{base}.protocols[{index}]");
            if let Some(first) = self.protocols.iter().position(|p| p == proto)
                && first != index
            {
                found.push(ConfigError::invalid(
                    path.clone(),
                    format!("same protocol as protocols[{first}]"),
                ));
            }
            if *proto == Protocol::H2c && (self.tls.is_some() || with_h2) {
                found.push(ConfigError::invalid(
                    path,
                    "h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)",
                ));
            }
        }
        if let Some(tls) = &self.tls {
            tls.faults(&format!("{base}.tls"), &mut found);
        }
        found
    }
}

impl Tls {
    fn faults(&self, base: &str, found: &mut Vec<ConfigError>) {
        let from = self.sources(base, found);
        unpaired(
            base,
            ["certFile", "keyFile"],
            from.files,
            "certFile and keyFile go together",
            found,
        );
        unpaired(
            base,
            ["cert", "key"],
            from.refs,
            "cert and key go together",
            found,
        );
        for (name, secret) in [("cert", &self.cert), ("key", &self.key)] {
            if let Some(secret) = secret {
                secret_faults(format!("{base}.{name}"), secret, found);
            }
        }
        if let Some(self_signed) = &self.self_signed {
            if from.files.contains(&true) || from.refs.contains(&true) {
                found.push(ConfigError::invalid(
                    format!("{base}.selfSigned"),
                    "only without certFile, keyFile, cert and key",
                ));
            }
            self_signed.faults(&format!("{base}.selfSigned.hosts"), found);
        }
        // `applyDefaults` (`defaults.go`) turns an empty minVersion into 1.2 before the check
        if let Some(version) = self.min_version.as_deref().filter(|v| !v.is_empty())
            && !matches!(version, "1.2" | "1.3")
        {
            found.push(ConfigError::invalid(
                format!("{base}.minVersion"),
                "expected one of: 1.2, 1.3",
            ));
        }
    }

    /// Which of the certificate settings are written, and the fault of writing both kinds.
    fn sources(&self, base: &str, found: &mut Vec<ConfigError>) -> CertSettings {
        let file = |path: &Option<String>| path.as_deref().is_some_and(|f| !f.is_empty());
        let from = CertSettings {
            files: [file(&self.cert_file), file(&self.key_file)],
            refs: [&self.cert, &self.key].map(|secret| secret.as_ref().is_some_and(Secret::is_set)),
        };
        if from.files.contains(&true) && from.refs.contains(&true) {
            found.push(ConfigError::invalid(
                base,
                "one source only: certFile and keyFile, or cert and key, or none for a self-signed certificate",
            ));
        }
        from
    }
}

/// The certificate settings that hold something, the certificate before the key.
#[derive(Clone, Copy)]
struct CertSettings {
    /// `certFile` and `keyFile`.
    files: [bool; 2],
    /// `cert` and `key`.
    refs: [bool; 2],
}

/// The fault of one setting of a pair without the other, told at the missing one.
fn unpaired(
    base: &str,
    [first, second]: [&str; 2],
    [has_first, has_second]: [bool; 2],
    reason: &str,
    found: &mut Vec<ConfigError>,
) {
    if has_first != has_second {
        let missing = if has_first { second } else { first };
        found.push(ConfigError::invalid(format!("{base}.{missing}"), reason));
    }
}

/// The faults of the secret at `path`, which names no file.
fn secret_faults(path: String, secret: &Secret, found: &mut Vec<ConfigError>) {
    found.extend(secret.check(&path).err());
    if secret.from_file.as_deref().is_some_and(|f| !f.is_empty()) {
        found.push(ConfigError::invalid(
            path,
            "fromFile is not accepted here: use certFile and keyFile, which are read again when the files change",
        ));
    }
}

impl SelfSigned {
    fn faults(&self, path: &str, found: &mut Vec<ConfigError>) {
        if self.hosts.len() > MAX_SELF_SIGNED_HOSTS {
            found.push(ConfigError::invalid(
                path,
                format!("expected at most {MAX_SELF_SIGNED_HOSTS} hosts"),
            ));
        }
        for (index, host) in self.hosts.iter().enumerate() {
            if host.parse::<std::net::IpAddr>().is_err() && !valid_host_name(host) {
                found.push(ConfigError::invalid(
                    format!("{path}[{index}]"),
                    "expected a DNS name or an IP address",
                ));
            }
        }
    }
}
