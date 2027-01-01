//! The certificate of a TLS listener: the pair of files (looked at again at an interval), the pair given as secrets
//! (read once) or a generated self-signed certificate, and what `/info` says of it.
//!
//! Go to Rust map: `internal/relay/tlscert` (`Store`, `NewSelfSigned`, `NewStatic`) -> [`Identity`];
//! `internal/relay/api/certregistry.go` -> [`CertRegistry`]; `model.ListenerInfo` -> [`ListenerInfo`].
//!
//! The Go store looks at the files from the handshake that finds the interval over; this one looks at them from a loop
//! that [`Identity::keep_fresh`] runs on the injected waiter, so no handshake and no runtime thread waits for a disk.
//! The observable rule is the same: a changed pair is served by the handshakes that come within about one interval, the
//! open connections keep theirs, and a pair that does not load keeps the last good one.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt::{self, Write};
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use jiff::{SignedDuration, Timestamp};
use rustls::crypto::aws_lc_rs::sign::any_supported_type;
use rustls::crypto::aws_lc_rs::{Ticketer, cipher_suite, default_provider, kx_group};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::{ClientHello, NoServerSessionStorage, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::version::{TLS12, TLS13};
use rustls::{ServerConfig, SupportedCipherSuite, SupportedProtocolVersion};
use semaffore_config::{Secret, Tls, is_dns_name, shown_name};
use semaffore_core::{Lookup, Waiter, decode_base64, guarded, pause};
use semaffore_eval::Clock;
use serde::Serialize;

/// How long a generated certificate is valid (`tlscert.Validity`).
const VALIDITY_SECONDS: i64 = 365 * 24 * 60 * 60;
/// How long before its end a generated certificate is replaced (`tlscert.RenewBefore`).
const RENEW_BEFORE_SECONDS: i64 = 30 * 24 * 60 * 60;
/// Subtracted from the start of the validity, to absorb the clock skew of the clients (`backdate`).
const BACKDATE_SECONDS: i64 = 5 * 60;
const COMMON_NAME: &str = "semaphore relay (self-signed)";
const ORGANIZATION: &str = "Semaphore";

/// Why a certificate could not be loaded or generated. No text holds key material.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TlsError {
    /// A file could not be read.
    #[error("tls: cannot load the certificate: {what} file {path:?}: {source}")]
    Read {
        /// `certificate` or `key`.
        what: &'static str,
        /// The path of the file, as the file names it.
        path: String,
        /// The error of the system.
        source: std::io::Error,
    },
    /// The files do not form a pair.
    #[error("tls: cannot load the certificate: {cert:?} and {key:?} are not a valid pair: {fault}")]
    Pair {
        /// The certificate file.
        cert: String,
        /// The key file.
        key: String,
        /// What is wrong.
        fault: PairFault,
    },
    /// The certificate and the key given as secrets do not form a pair.
    #[error(
        "tls: cannot load the certificate: \"tls.cert\" and \"tls.key\" are not a valid pair: {0}"
    )]
    Secrets(PairFault),
    /// The self-signed certificate could not be made.
    #[error("tls: cannot generate the certificate: {0}")]
    Generate(&'static str),
    /// The TLS configuration of the listener could not be built.
    #[error("tls: cannot build the listener configuration: {0}")]
    Config(rustls::Error),
}

/// What is wrong with a certificate and a key, without quoting either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairFault {
    /// The certificate holds no PEM certificate block.
    NoCertificate,
    /// The certificate is not a valid PEM or X.509 certificate.
    BadCertificate,
    /// The key holds no PEM private key block.
    NoKey,
    /// The key is not a valid PEM private key.
    BadKey,
    /// The key is of a type that is not supported.
    UnsupportedKey,
    /// The key is not the key of the certificate.
    Mismatch,
}

impl fmt::Display for PairFault {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::NoCertificate => "tls: failed to find any PEM data in certificate input",
            Self::BadCertificate => "tls: failed to parse the certificate",
            Self::NoKey => "tls: failed to find any PEM data in key input",
            Self::BadKey => "tls: failed to parse private key",
            Self::UnsupportedKey => "tls: unknown private key type",
            Self::Mismatch => "tls: private key does not match public key",
        })
    }
}

/// Where the certificate of a listener comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub enum CertOrigin {
    /// A pair of PEM files, looked at again at an interval.
    #[serde(rename = "files")]
    Files,
    /// A pair given as secrets, read once at the start.
    #[serde(rename = "env")]
    Env,
    /// A certificate generated at the start and renewed before it ends.
    #[serde(rename = "selfSigned")]
    SelfSigned,
}

/// A text that never prints: the PEM of a private key.
#[derive(Clone)]
pub struct Redacted(Vec<u8>);

impl Redacted {
    /// Wrap the PEM text.
    #[must_use]
    pub const fn new(pem: Vec<u8>) -> Self {
        Self(pem)
    }
}

impl fmt::Debug for Redacted {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Redacted(..)")
    }
}

/// The names of a generated certificate besides `localhost` and the loopback addresses.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelfSignedSpec {
    /// The host of the address the listener binds.
    pub bind_host: String,
    /// `tls.selfSigned.hosts`.
    pub hosts: Vec<String>,
    /// The host name of the machine, when it could be read.
    pub hostname: Option<String>,
}

impl SelfSignedSpec {
    /// Whether a certificate can be generated for it, without generating one: nothing is made and nothing is logged.
    ///
    /// # Errors
    /// [`TlsError::Generate`] for a host name that a certificate cannot hold.
    ///
    /// ```
    /// use semaffore_http::SelfSignedSpec;
    ///
    /// let spec = SelfSignedSpec {
    ///     bind_host: String::new(),
    ///     hosts: vec!["relay.example".to_owned()],
    ///     hostname: None,
    /// };
    /// assert!(spec.check().is_ok());
    /// ```
    pub fn check(&self) -> Result<(), TlsError> {
        ia5_names(names(self).0).map(drop)
    }
}

/// The source of the certificate of one listener.
#[derive(Debug, Clone)]
pub enum CertSource {
    /// `tls.certFile` and `tls.keyFile`.
    Files {
        /// The PEM certificate chain, the leaf first.
        cert_file: PathBuf,
        /// The PEM private key of the leaf.
        key_file: PathBuf,
    },
    /// `tls.cert` and `tls.key`, resolved.
    Pem {
        /// The PEM certificate chain.
        cert: Vec<u8>,
        /// The PEM private key.
        key: Redacted,
    },
    /// No file and no secret: a generated certificate.
    SelfSigned(SelfSignedSpec),
}

/// A `tls.cert` or `tls.key` that cannot be resolved; the text names the key and the variable.
///
/// ```
/// use semaffore_http::PemSecretError;
///
/// let error = PemSecretError { index: 0, key: "key", why: "not set".to_owned() };
/// assert_eq!(error.to_string(), "server.listeners[0].tls: key: not set");
/// ```
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("server.listeners[{index}].tls: {key}: {why}")]
pub struct PemSecretError {
    /// The position of the listener in the file.
    pub index: usize,
    /// `cert` or `key`.
    pub key: &'static str,
    /// What is wrong, naming the variable and never its value.
    pub why: String,
}

impl CertSource {
    /// Where the certificate of a `tls` block comes from: its pair of files, else its pair of secrets, else a generated
    /// one for the bind host of `address`. `of_host` adds the name of the host, read from a file of the host: for a
    /// certificate that is served, never for the offline rules.
    ///
    /// # Errors
    /// [`PemSecretError`] for a secret that cannot be resolved; `index` is the listener's position in the file.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Role};
    /// use semaffore_http::CertSource;
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
    /// let text = "version: 2\nserver: {listeners: [{name: main, address: ':1', protocols: [h2]}]}\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let block = bootstrap.server.listener(Role::Api).and_then(|(_, l)| l.tls_block());
    /// let block = block.ok_or("no tls block")?;
    /// let source = CertSource::from_tls(&block, 0, ":1", &|_| None, false).await?;
    /// assert!(matches!(source, CertSource::SelfSigned(_)));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub async fn from_tls(
        block: &Tls,
        index: usize,
        address: &str,
        var: &Lookup,
        of_host: bool,
    ) -> Result<Self, PemSecretError> {
        if let (Some(cert_file), Some(key_file)) = (
            block.cert_file.as_deref().filter(|f| !f.is_empty()),
            block.key_file.as_deref().filter(|f| !f.is_empty()),
        ) {
            return Ok(Self::Files {
                cert_file: cert_file.into(),
                key_file: key_file.into(),
            });
        }
        if let (Some(cert), Some(key)) = (&block.cert, &block.key) {
            return Ok(Self::Pem {
                cert: pem_secret(cert, index, "cert", var)?,
                key: Redacted::new(pem_secret(key, index, "key", var)?),
            });
        }
        let bind_host = address
            .rsplit_once(':')
            .map_or("", |(host, _)| {
                host.trim_start_matches('[').trim_end_matches(']')
            })
            .to_owned();
        let hostname = if of_host {
            tokio::fs::read_to_string("/proc/sys/kernel/hostname")
                .await
                .ok()
                .map(|name| name.trim().to_owned())
        } else {
            None
        };
        Ok(Self::SelfSigned(SelfSignedSpec {
            bind_host,
            hosts: block
                .self_signed
                .as_ref()
                .map_or_else(Vec::new, |s| s.hosts.clone()),
            hostname,
        }))
    }
}

/// The PEM text of `tls.cert` or `tls.key` (`fromEnv` or `fromEnvB64`); a file is refused by the validation.
fn pem_secret(
    secret: &Secret,
    index: usize,
    key: &'static str,
    var: &Lookup,
) -> Result<Vec<u8>, PemSecretError> {
    let fail = |why: String| PemSecretError { index, key, why };
    let (name, encoded) = match (&secret.from_env, &secret.from_env_b64) {
        (Some(name), _) => (name, false),
        (None, Some(name)) => (name, true),
        (None, None) => return Err(fail("not set".to_owned())),
    };
    let shown = shown_name(name);
    let value =
        var(name).ok_or_else(|| fail(format!("environment variable {shown} is not set")))?;
    let text = if encoded {
        // semaphore `decodeBase64`: either alphabet, padded or not, white space anywhere (`base64` wraps its lines)
        decode_base64(&value)
            .ok_or_else(|| fail(format!("environment variable {shown} is not valid base64")))?
    } else {
        value
    };
    if text.trim().is_empty() {
        return Err(fail(format!("environment variable {shown} is empty")));
    }
    Ok(text.into_bytes())
}

/// What a listener needs to serve TLS.
#[derive(Debug, Clone)]
pub struct TlsSettings {
    /// The role of the listener, `api` or `ops`: the name `/info` and the logs use.
    pub name: String,
    /// Where the certificate comes from.
    pub source: CertSource,
    /// `tls.minVersion: "1.3"`; TLS 1.2 is the lowest otherwise.
    pub min_tls13: bool,
    /// The protocol `h2` is on.
    pub http2: bool,
}

/// What `/info` says of the certificate of a TLS listener: `model.ListenerInfo`. It never holds a private key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct ListenerInfo {
    /// The start of the validity, UTC.
    #[serde(rename = "notBefore")]
    pub not_before: String,
    /// The end of the validity, UTC.
    #[serde(rename = "notAfter")]
    pub not_after: String,
    /// The role of the listener.
    pub name: String,
    /// Where the certificate comes from.
    pub source: CertOrigin,
    /// The SHA-256 of the DER certificate, in lower case hexadecimal.
    #[serde(rename = "fingerprintSha256")]
    pub fingerprint: String,
    /// The PEM certificate, public part only; set for a generated certificate so that a client can pin it.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub certificate: String,
    /// The DNS names and the IP addresses of the certificate.
    pub names: Option<Vec<String>>,
}

/// What `/info` says of the certificates, by listener name.
#[derive(Debug, Default)]
pub struct CertRegistry {
    by_name: ArcSwap<BTreeMap<String, ListenerInfo>>,
}

impl CertRegistry {
    /// Keep what `/info` says of one listener.
    pub fn set(&self, info: &ListenerInfo) {
        self.by_name.rcu(|map| {
            let mut next = BTreeMap::clone(map);
            next.insert(info.name.clone(), info.clone());
            next
        });
    }

    /// The listeners by name; empty when no listener serves TLS.
    #[must_use]
    pub fn snapshot(&self) -> Vec<ListenerInfo> {
        self.by_name.load().values().cloned().collect()
    }
}

/// What Go's `crypto/tls` (1.27, as semaphore configures it: `MinVersion` and the certificate, nothing else) picks
/// from a `ClientHello`, as far as rustls lets a configuration say it. rustls takes one configuration per connection
/// and ranks the groups itself (P-384 above X25519, whatever the order of the provider), so each configuration here
/// holds the hybrids and one classical group, and the hello picks among them.
///
/// * Suites: the server's order. AES-GCM first when this machine has the instructions and the first suite of the client
///   that Go knows is AES-GCM, else `ChaCha20` first.
/// * Groups: a hybrid the client supports, else the client's first classical group. That is Go's TLS 1.2 choice, and
///   its TLS 1.3 choice for a client that sends one classical key share, for its first group (rustls does not show
///   the key shares).
#[derive(Debug)]
pub(crate) struct Negotiation {
    aes_first: [Arc<ServerConfig>; 3],
    chacha_first: [Arc<ServerConfig>; 3],
}

impl Negotiation {
    pub(crate) fn config(&self, hello: &ClientHello<'_>) -> Arc<ServerConfig> {
        let by_suite = match hello
            .cipher_suites()
            .iter()
            .find_map(|suite| go_knows_as_aes_gcm(u16::from(*suite)))
        {
            Some(true) => &self.aes_first,
            Some(false) | None => &self.chacha_first,
        };
        // without a group in common the handshake fails with whichever configuration
        let classical = hello
            .named_groups()
            .unwrap_or_default()
            .iter()
            .find_map(|offered| {
                CLASSICAL_GROUPS
                    .iter()
                    .position(|group| group.name() == *offered)
            })
            .unwrap_or(0);
        let [p384, x25519, p256] = by_suite;
        Arc::clone(match classical {
            1 => x25519,
            2 => p256,
            _ => p384,
        })
    }
}

/// Whether a suite is one of AES-GCM with an ephemeral or a TLS 1.3 key exchange (`aesgcmCiphers`); `None` for a
/// suite Go does not know (GREASE, the renegotiation signal), which `isAESGCMPreferred` passes over.
const fn go_knows_as_aes_gcm(suite: u16) -> Option<bool> {
    match suite {
        0x1301 | 0x1302 | 0xc02b | 0xc02c | 0xc02f | 0xc030 => Some(true),
        0x1303 | 0xcca8 | 0xcca9 | 0xc007 | 0xc009 | 0xc00a | 0xc011 | 0xc012 | 0xc013 | 0xc014
        | 0xc023 | 0xc027 | 0x0005 | 0x000a | 0x002f | 0x0035 | 0x003c | 0x009c | 0x009d => {
            Some(false)
        }
        _ => None,
    }
}

/// `hasAESGCMHardwareSupport`.
fn has_aes_gcm_hardware() -> bool {
    #[cfg(target_arch = "x86_64")]
    return std::arch::is_x86_feature_detected!("aes")
        && std::arch::is_x86_feature_detected!("pclmulqdq")
        && std::arch::is_x86_feature_detected!("sse4.1")
        && std::arch::is_x86_feature_detected!("ssse3");
    #[cfg(target_arch = "aarch64")]
    return std::arch::is_aarch64_feature_detected!("aes")
        && std::arch::is_aarch64_feature_detected!("pmull");
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    return false;
}

/// `defaultCipherSuitesTLS13` and then `cipherSuitesPreferenceOrder`, of the suites the provider has. It lacks the
/// ECDHE CBC suites that Go also offers for TLS 1.2.
const AES_FIRST: &[SupportedCipherSuite] = &[
    cipher_suite::TLS13_AES_128_GCM_SHA256,
    cipher_suite::TLS13_AES_256_GCM_SHA384,
    cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
    cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
];

/// The same from the `NoAES` lists.
const CHACHA_FIRST: &[SupportedCipherSuite] = &[
    cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS13_AES_128_GCM_SHA256,
    cipher_suite::TLS13_AES_256_GCM_SHA384,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
    cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
];

/// The post-quantum hybrids Go 1.27 enables by default, in its order.
const HYBRID_GROUPS: [&dyn SupportedKxGroup; 3] = [
    kx_group::X25519MLKEM768,
    kx_group::SECP256R1MLKEM768,
    kx_group::SECP384R1MLKEM1024,
];

/// Go's classical groups that the provider has (it lacks P-521), in the order of [`Negotiation`]'s configurations.
const CLASSICAL_GROUPS: [&dyn SupportedKxGroup; 3] =
    [kx_group::SECP384R1, kx_group::X25519, kx_group::SECP256R1];

struct Resolver(Arc<ArcSwap<CertifiedKey>>);

impl fmt::Debug for Resolver {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Resolver")
    }
}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.load_full())
    }
}

/// The name of the reload in the line of a panic.
const RELOAD: &str = "tls certificate reload";

/// What [`Identity::keep_fresh`] watches.
enum Watched {
    Files {
        cert_file: PathBuf,
        key_file: PathBuf,
        last: (Vec<u8>, Vec<u8>),
    },
    Static,
    SelfSigned(SelfSignedSpec),
}

/// The certificate a listener serves now, and what keeps it fresh.
pub struct Identity {
    settings_name: String,
    min_tls13: bool,
    http2: bool,
    current: Arc<ArcSwap<CertifiedKey>>,
    watched: Watched,
    registry: Arc<CertRegistry>,
    clock: Arc<dyn Clock + Send + Sync>,
}

impl fmt::Debug for Identity {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Identity")
            .field("name", &self.settings_name)
            .finish_non_exhaustive()
    }
}

impl Identity {
    /// Read or generate the certificate once; what `/info` says of it is set in `registry`.
    ///
    /// # Errors
    /// [`TlsError`] when a file cannot be read, the files do not form a pair, or the generation fails. The start ends.
    pub async fn load(
        settings: TlsSettings,
        registry: Arc<CertRegistry>,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> Result<Self, TlsError> {
        let (certified, watched) = match settings.source {
            CertSource::Files {
                cert_file,
                key_file,
            } => {
                let (cert, key) = read_pair(&cert_file, &key_file).await?;
                let certified = pair(&cert, &key).map_err(|fault| TlsError::Pair {
                    cert: cert_file.display().to_string(),
                    key: key_file.display().to_string(),
                    fault,
                })?;
                let last = (cert, key);
                (
                    certified,
                    Watched::Files {
                        cert_file,
                        key_file,
                        last,
                    },
                )
            }
            CertSource::Pem { cert, key } => {
                let certified = pair(&cert, &key.0).map_err(TlsError::Secrets)?;
                (certified, Watched::Static)
            }
            CertSource::SelfSigned(spec) => {
                let certified = generate(&spec, clock.now())?;
                (certified, Watched::SelfSigned(spec))
            }
        };
        let identity = Self {
            settings_name: settings.name,
            min_tls13: settings.min_tls13,
            http2: settings.http2,
            current: Arc::new(ArcSwap::from_pointee(certified)),
            watched,
            registry,
            clock,
        };
        identity.publish();
        if let (Watched::SelfSigned(_), Some(info)) = (&identity.watched, identity.registry_entry())
        {
            tracing::warn!(
                listener = %identity.settings_name,
                fingerprint_sha256 = %info.fingerprint,
                names = ?info.names,
                not_after = %info.not_after,
                "listener serves a generated self-signed tls certificate: clients that do not pin it cannot verify the server"
            );
        }
        Ok(identity)
    }

    /// Whether the protocol `h2` is on.
    #[must_use]
    pub const fn http2(&self) -> bool {
        self.http2
    }

    const fn source(&self) -> CertOrigin {
        match self.watched {
            Watched::Files { .. } => CertOrigin::Files,
            Watched::Static => CertOrigin::Env,
            Watched::SelfSigned(_) => CertOrigin::SelfSigned,
        }
    }

    fn registry_entry(&self) -> Option<ListenerInfo> {
        let certified = self.current.load();
        describe(&certified, &self.settings_name, self.source())
    }

    fn publish(&self) {
        if let Some(info) = self.registry_entry() {
            self.registry.set(&info);
        }
    }

    /// The configurations of the listener: the lowest version, the protocols of ALPN in the order Go advertises
    /// them, the certificate that is current at each handshake, and every order of [`Negotiation`].
    ///
    /// # Errors
    /// [`TlsError::Config`] when the crypto provider refuses the protocol versions.
    pub(crate) fn negotiation(&self) -> Result<Negotiation, TlsError> {
        let versions: &[&SupportedProtocolVersion] = if self.min_tls13 {
            &[&TLS13]
        } else {
            &[&TLS13, &TLS12]
        };
        let resolver: Arc<dyn ResolvesServerCert> = Arc::new(Resolver(Arc::clone(&self.current)));
        // Stateless tickets, as Go's: the client holds the session, so no number of clients pushes one out. One
        // ticketer for all of them (a ticket made with one is resumed with any), made once for the listener, so a
        // reload of the certificate keeps the keys.
        let ticketer = Ticketer::new().map_err(TlsError::Config)?;
        let build = |suites: &[SupportedCipherSuite], classical| {
            let provider = CryptoProvider {
                cipher_suites: suites.to_vec(),
                kx_groups: HYBRID_GROUPS.iter().copied().chain([classical]).collect(),
                ..default_provider()
            };
            let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
                .with_protocol_versions(versions)
                .map_err(TlsError::Config)?
                .with_no_client_auth()
                .with_cert_resolver(Arc::clone(&resolver));
            config.ignore_client_order = true;
            config.ticketer = Arc::clone(&ticketer);
            // Go sends one ticket a handshake, and keeps no TLS 1.2 session ids
            config.send_tls13_tickets = 1;
            config.session_storage = Arc::new(NoServerSessionStorage {});
            config.alpn_protocols = if self.http2 {
                vec![b"h2".to_vec(), b"http/1.1".to_vec()]
            } else {
                vec![b"http/1.1".to_vec()]
            };
            Ok::<_, TlsError>(Arc::new(config))
        };
        let aes: &[SupportedCipherSuite] = if has_aes_gcm_hardware() {
            AES_FIRST
        } else {
            CHACHA_FIRST
        };
        let each = |suites| {
            Ok::<_, TlsError>([
                build(suites, CLASSICAL_GROUPS[0])?,
                build(suites, CLASSICAL_GROUPS[1])?,
                build(suites, CLASSICAL_GROUPS[2])?,
            ])
        };
        Ok(Negotiation {
            aes_first: each(aes)?,
            chacha_first: each(CHACHA_FIRST)?,
        })
    }

    /// Look at the files every `interval` (and renew a generated certificate that is due), until the future is dropped.
    /// A pair that does not load keeps the last good one; the same bad content is told once. The lines hold no path and
    /// no key material. A panic of a look, a renewal or the waiter is logged and the loop goes on.
    pub async fn keep_fresh(&self, waiter: &dyn Waiter, interval: Duration) -> Infallible {
        let mut last = match &self.watched {
            Watched::Files { last, .. } => Some(last.clone()),
            Watched::Static | Watched::SelfSigned(_) => None,
        };
        let mut told = false;
        loop {
            if matches!(self.watched, Watched::Static) {
                std::future::pending::<()>().await;
            }
            pause(RELOAD, waiter, interval).await;
            // a panic keeps the last good certificate: the swap is one store, and the next tick looks again
            let round = async {
                match &self.watched {
                    Watched::Files {
                        cert_file,
                        key_file,
                        ..
                    } => self.look(cert_file, key_file, &mut last, &mut told).await,
                    Watched::SelfSigned(spec) => self.renew(spec),
                    Watched::Static => {}
                }
            };
            guarded(RELOAD, round).await;
        }
    }

    async fn look(
        &self,
        cert_file: &PathBuf,
        key_file: &PathBuf,
        last: &mut Option<(Vec<u8>, Vec<u8>)>,
        told: &mut bool,
    ) {
        let Ok(mut content) = read_pair(cert_file, key_file).await else {
            // told once for as long as the files stay unreadable, not on every tick
            if !std::mem::replace(told, true) {
                self.reload_failed("a certificate file cannot be read");
            }
            return;
        };
        *told = false;
        if last.as_ref() == Some(&content) {
            return;
        }
        let mut loaded = pair(&content.0, &content.1);
        if loaded.is_err() {
            // the two files are read one after the other: a swap between the reads gives a certificate of one
            // generation and a key of the other; read once more before calling it a failure
            let Ok(again) = read_pair(cert_file, key_file).await else {
                self.reload_failed("a certificate file cannot be read");
                return;
            };
            content = again;
            loaded = pair(&content.0, &content.1);
        }
        match loaded {
            Ok(certified) => {
                *last = Some(content);
                self.current.store(Arc::new(certified));
                self.publish();
                tracing::info!(listener = %self.settings_name, "tls certificate reloaded");
            }
            Err(fault) => {
                // remembered, so that the same bad content is told once
                *last = Some(content);
                self.reload_failed(&fault.to_string());
            }
        }
    }

    fn reload_failed(&self, why: &str) {
        tracing::warn!(
            listener = %self.settings_name,
            reason = why,
            "tls certificate reload failed, keeping the last good one"
        );
    }

    fn renew(&self, spec: &SelfSignedSpec) {
        let now = self.clock.now();
        let due = self
            .registry_entry()
            .and_then(|info| info.not_after.parse::<Timestamp>().ok())
            .and_then(|end| {
                end.checked_sub(SignedDuration::from_secs(RENEW_BEFORE_SECONDS))
                    .ok()
            });
        if due.is_none_or(|due| now < due) {
            return;
        }
        match generate(spec, now) {
            Ok(certified) => {
                self.current.store(Arc::new(certified));
                self.publish();
                if let Some(info) = self.registry_entry() {
                    tracing::info!(
                        listener = %self.settings_name,
                        fingerprint_sha256 = %info.fingerprint,
                        not_after = %info.not_after,
                        "self-signed tls certificate renewed"
                    );
                }
            }
            Err(error) => tracing::warn!(
                listener = %self.settings_name,
                error = %error,
                "self-signed tls certificate not renewed: the current one stays in use"
            ),
        }
    }
}

async fn read_pair(
    cert_file: &PathBuf,
    key_file: &PathBuf,
) -> Result<(Vec<u8>, Vec<u8>), TlsError> {
    let cert = tokio::fs::read(cert_file)
        .await
        .map_err(|source| TlsError::Read {
            what: "certificate",
            path: cert_file.display().to_string(),
            source,
        })?;
    let key = tokio::fs::read(key_file)
        .await
        .map_err(|source| TlsError::Read {
            what: "key",
            path: key_file.display().to_string(),
            source,
        })?;
    Ok((cert, key))
}

/// The pair of a PEM chain and a PEM key (PKCS#8, PKCS#1 or SEC1), checked: the key is the key of the leaf.
fn pair(cert_pem: &[u8], key_pem: &[u8]) -> Result<CertifiedKey, PairFault> {
    let chain = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| PairFault::BadCertificate)?;
    if chain.is_empty() {
        return Err(PairFault::NoCertificate);
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|error| {
        if matches!(error, pem::Error::NoItemsFound) {
            PairFault::NoKey
        } else {
            PairFault::BadKey
        }
    })?;
    let signing = any_supported_type(&key).map_err(|_| PairFault::UnsupportedKey)?;
    let certified = CertifiedKey::new(chain, signing);
    certified.keys_match().map_err(|_| PairFault::Mismatch)?;
    describe(&certified, "", CertOrigin::Files).ok_or(PairFault::BadCertificate)?;
    Ok(certified)
}

/// What `/info` says of the leaf of `certified`; none when the leaf does not parse.
fn describe(certified: &CertifiedKey, name: &str, source: CertOrigin) -> Option<ListenerInfo> {
    let der = certified.cert.first()?;
    let (_, leaf) = x509_parser::parse_x509_certificate(der.as_ref()).ok()?;
    let validity = leaf.validity();
    let mut names = Vec::new();
    let mut addresses = Vec::new();
    if let Ok(Some(san)) = leaf.subject_alternative_name() {
        for general in &san.value.general_names {
            match general {
                x509_parser::extensions::GeneralName::DNSName(dns) => names.push((*dns).to_owned()),
                x509_parser::extensions::GeneralName::IPAddress(raw) => {
                    if let Some(ip) = ip_of(raw) {
                        addresses.push(ip.to_string());
                    }
                }
                _ => {}
            }
        }
    }
    names.extend(addresses);
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, der.as_ref());
    let fingerprint = digest
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        });
    Some(ListenerInfo {
        not_before: Timestamp::from_second(validity.not_before.timestamp())
            .ok()?
            .to_string(),
        not_after: Timestamp::from_second(validity.not_after.timestamp())
            .ok()?
            .to_string(),
        name: name.to_owned(),
        source,
        fingerprint,
        certificate: if source == CertOrigin::SelfSigned {
            pem_of(der.as_ref())
        } else {
            String::new()
        },
        names: if names.is_empty() { None } else { Some(names) },
    })
}

fn ip_of(raw: &[u8]) -> Option<IpAddr> {
    if let Ok(v4) = <[u8; 4]>::try_from(raw) {
        return Some(IpAddr::from(v4));
    }
    <[u8; 16]>::try_from(raw).ok().map(IpAddr::from)
}

/// The PEM of a certificate, as `pem.EncodeToMemory` writes it: 64 columns, a line feed after each line.
fn pem_of(der: &[u8]) -> String {
    let body = STANDARD.encode(der);
    let mut out = String::from("-----BEGIN CERTIFICATE-----\n");
    for line in body.as_bytes().chunks(64) {
        out.push_str(&String::from_utf8_lossy(line));
        out.push('\n');
    }
    out.push_str("-----END CERTIFICATE-----\n");
    out
}

/// `localhost`, the loopback addresses, the host name of the machine, the bind address and the extra hosts, without
/// duplicates and without an unspecified address.
fn names(spec: &SelfSignedSpec) -> (Vec<String>, Vec<IpAddr>) {
    let mut dns = vec!["localhost".to_owned()];
    let mut ips = vec![
        IpAddr::from([127, 0, 0, 1]),
        IpAddr::from(std::net::Ipv6Addr::LOCALHOST),
    ];
    let mut add = |host: &str| {
        let host = host.trim();
        if host.is_empty() {
            return;
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            if !ip.is_unspecified() && !ips.contains(&ip) {
                ips.push(ip);
            }
        } else if !dns.iter().any(|known| known == host) {
            dns.push(host.to_owned());
        }
    };
    // the host name and the bind address come from the machine and the file: a value that a certificate cannot hold is
    // left out, it must not stop the start
    if let Some(name) = spec.hostname.as_deref().map(str::trim)
        && (name.parse::<IpAddr>().is_ok() || is_dns_name(name))
    {
        add(name);
    }
    let bind = spec.bind_host.trim();
    if bind.parse::<IpAddr>().is_ok() || is_dns_name(bind) {
        add(bind);
    }
    for host in &spec.hosts {
        add(host);
    }
    (dns, ips)
}

/// The DNS names as a certificate holds them.
fn ia5_names(dns: Vec<String>) -> Result<Vec<rcgen::string::Ia5String>, TlsError> {
    dns.into_iter()
        .map(|name| {
            rcgen::string::Ia5String::try_from(name).map_err(|_| TlsError::Generate("name"))
        })
        .collect()
}

/// A new self-signed certificate (ECDSA P-256, valid one year from five minutes before `now`).
fn generate(spec: &SelfSignedSpec, now: Timestamp) -> Result<CertifiedKey, TlsError> {
    let fail = |why: &'static str| TlsError::Generate(why);
    let start = now
        .as_second()
        .checked_sub(BACKDATE_SECONDS)
        .ok_or_else(|| fail("date"))?;
    let end = now
        .as_second()
        .checked_add(VALIDITY_SECONDS)
        .ok_or_else(|| fail("date"))?;
    let (dns, ips) = names(spec);
    let mut params = rcgen::CertificateParams::default();
    params.not_before =
        time::OffsetDateTime::from_unix_timestamp(start).map_err(|_| fail("date"))?;
    params.not_after = time::OffsetDateTime::from_unix_timestamp(end).map_err(|_| fail("date"))?;
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, COMMON_NAME);
    params
        .distinguished_name
        .push(rcgen::DnType::OrganizationName, ORGANIZATION);
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    params.is_ca = rcgen::IsCa::ExplicitNoCa;
    for name in ia5_names(dns)? {
        params.subject_alt_names.push(rcgen::SanType::DnsName(name));
    }
    for ip in ips {
        params.subject_alt_names.push(rcgen::SanType::IpAddress(ip));
    }
    let key = rcgen::KeyPair::generate().map_err(|_| fail("key"))?;
    let cert = params.self_signed(&key).map_err(|_| fail("certificate"))?;
    let private = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let signing = any_supported_type(&private).map_err(|_| fail("key"))?;
    Ok(CertifiedKey::new(vec![cert.der().clone()], signing))
}
