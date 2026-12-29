//! Why a connection cannot be made: the relay's own dial, by the TYPE of what fails.
//!
//! GLIDE flattens every failure to make a connection (a refused port, a name that does not resolve, a failed TLS
//! handshake, a silent server) to the same text ("... timed out") after its own retries, so the class of such a failure
//! cannot be read from the error of the client. Semaphore reads it from typed errors of the dial (`connectcheck.Classify`:
//! `*net.DNSError`, `syscall.ECONNREFUSED`, `tls.RecordHeaderError` and `x509` errors, a deadline). This does the same,
//! one step at a time, with the kind of the error of each step:
//!
//! | step | failure | class |
//! |---|---|---|
//! | resolve the name | any error, no address, or no answer in the bound | `dns` |
//! | connect the socket | `io::ErrorKind::ConnectionRefused` | `refused` |
//! | connect the socket | `io::ErrorKind::TimedOut`, or no answer in the bound | `timeout` |
//! | connect the socket | any other kind | `other` |
//! | TLS handshake (only when `tls.enable`) | a `rustls::Error` in the chain, or `io::ErrorKind::InvalidData` | `tls`, with the reason of a refused certificate ([`TlsFault`]) |
//! | TLS handshake | no answer in the bound, or `io::ErrorKind::TimedOut` | `timeout` |
//! | TLS handshake | any other kind | `other` |
//! | all steps pass | the client failed for another reason | none (the class is `other`) |
//!
//! A name that resolves to several addresses is tried address by address, as Go's `net.Dialer` does: one that passes
//! ends the dial, otherwise the class is that of the first failure. The roots are the system roots plus the bundle
//! of the connection (semaphore `tlsroots`), for the dial and for the client alike.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use rustls::CertificateError;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use semaffore_core::{Class, TlsFault};
use tokio::net::TcpStream;

/// The certificates the platform trusts, read once and shared.
pub type SystemRoots = Arc<[CertificateDer<'static>]>;

/// What a connection trusts: the system roots and, in addition, the CA bundle of the connection.
#[derive(Clone)]
pub struct Roots {
    system: SystemRoots,
    bundle: Option<Vec<u8>>,
}

impl Roots {
    /// The roots of `system` plus the PEM of `bundle`.
    #[must_use]
    pub const fn new(system: SystemRoots, bundle: Option<Vec<u8>>) -> Self {
        Self { system, bundle }
    }

    /// The same set as PEM texts, the form the GLIDE client takes (`root_certs`): it trusts these and nothing else.
    #[must_use]
    pub fn pems(&self) -> Vec<Vec<u8>> {
        let engine = base64::engine::general_purpose::STANDARD;
        let mut all: Vec<Vec<u8>> = self
            .system
            .iter()
            .map(|cert| {
                let text = engine.encode(cert.as_ref());
                let letters: Vec<char> = text.chars().collect();
                let mut pem = String::from("-----BEGIN CERTIFICATE-----\n");
                for line in letters.chunks(64) {
                    pem.extend(line);
                    pem.push('\n');
                }
                pem.push_str("-----END CERTIFICATE-----\n");
                pem.into_bytes()
            })
            .collect();
        all.extend(self.bundle.iter().cloned());
        all
    }

    fn store(&self) -> Option<rustls::RootCertStore> {
        let mut roots = rustls::RootCertStore::empty();
        for cert in self.system.iter() {
            // a root the store does not take is left out, as a client does
            drop(roots.add(cert.clone()));
        }
        if let Some(pem) = &self.bundle {
            for cert in CertificateDer::pem_slice_iter(pem).flatten() {
                roots.add(cert).ok()?;
            }
        }
        Some(roots)
    }
}

/// What the relay dials, kept from the connection settings.
#[derive(Clone)]
pub struct Dial {
    host: String,
    port: u16,
    tls: Option<Roots>,
    /// The bound of the whole dial.
    bound: Duration,
}

impl Dial {
    /// The dial of the first of `addresses`; `roots` is set when TLS is on.
    #[must_use]
    pub fn of(addresses: &[(String, u16)], roots: Option<Roots>, bound: Duration) -> Option<Self> {
        addresses.first().map(|(host, port)| Self {
            host: host.clone(),
            port: *port,
            tls: roots,
            bound,
        })
    }

    /// The class of the failure to make the connection, `None` when every step passes.
    pub async fn class(&self) -> Option<Class> {
        let lookup = async {
            tokio::net::lookup_host((self.host.as_str(), self.port))
                .await
                .map(Iterator::collect::<Vec<SocketAddr>>)
        };
        self.class_with(lookup).await
    }

    /// Like [`Self::class`], with the lookup of the name given (a resolver that answers as the test wants).
    pub async fn class_with<F>(&self, lookup: F) -> Option<Class>
    where
        F: Future<Output = std::io::Result<Vec<SocketAddr>>>,
    {
        // one deadline for the steps: the whole dial is bounded by the connect timeout
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(self.bound).unwrap_or(now);
        let Ok(Ok(addresses)) = tokio::time::timeout_at(deadline, lookup).await else {
            return Some(Class::Dns);
        };
        if addresses.is_empty() {
            return Some(Class::Dns);
        }
        let mut first = None;
        let mut left = addresses.len();
        for address in addresses {
            match self.try_address(address, deadline, left).await {
                None => return None,
                Some(class) => {
                    first.get_or_insert(class);
                }
            }
            left = left.saturating_sub(1);
        }
        first
    }

    /// One address: connect, then the handshake when TLS is on. `left` addresses (this one included) share the time.
    async fn try_address(
        &self,
        address: SocketAddr,
        deadline: tokio::time::Instant,
        left: usize,
    ) -> Option<Class> {
        let now = tokio::time::Instant::now();
        let remaining = deadline.saturating_duration_since(now);
        let share = remaining
            .checked_div(u32::try_from(left).unwrap_or(1).max(1))
            .unwrap_or(remaining);
        let slice = now.checked_add(share).unwrap_or(deadline);
        let stream = match tokio::time::timeout_at(slice, TcpStream::connect(address)).await {
            Err(_) => return Some(Class::Timeout),
            Ok(Err(err)) => {
                return Some(match err.kind() {
                    std::io::ErrorKind::ConnectionRefused => Class::Refused,
                    std::io::ErrorKind::TimedOut => Class::Timeout,
                    _ => Class::Other,
                });
            }
            Ok(Ok(stream)) => stream,
        };
        let roots = self.tls.as_ref()?;
        let name = ServerName::try_from(self.host.clone()).ok()?;
        let connector = tokio_rustls::TlsConnector::from(Arc::new(Self::config(roots)?));
        match tokio::time::timeout_at(deadline, connector.connect(name, stream)).await {
            Err(_) => Some(Class::Timeout),
            Ok(Ok(_)) => None,
            Ok(Err(err)) => Some(Self::handshake_class(&err)),
        }
    }

    fn handshake_class(err: &std::io::Error) -> Class {
        let typed = err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>());
        match (typed, err.kind()) {
            (Some(tls), _) => Class::Tls(Self::fault(tls)),
            (None, std::io::ErrorKind::InvalidData) => Class::Tls(TlsFault::Other),
            (None, std::io::ErrorKind::TimedOut) => Class::Timeout,
            (None, _) => Class::Other,
        }
    }

    /// The reason of a refused certificate, from the type of the error: no text of it is read.
    fn fault(err: &rustls::Error) -> TlsFault {
        let rustls::Error::InvalidCertificate(why) = err else {
            return TlsFault::Other;
        };
        match why {
            CertificateError::UnknownIssuer => TlsFault::UnknownIssuer,
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
                TlsFault::NameMismatch
            }
            CertificateError::Expired
            | CertificateError::ExpiredContext { .. }
            | CertificateError::NotValidYet
            | CertificateError::NotValidYetContext { .. } => TlsFault::Expired,
            CertificateError::Other(other)
                if matches!(
                    other.0.downcast_ref::<webpki::Error>(),
                    Some(webpki::Error::CaUsedAsEndEntity)
                ) =>
            {
                TlsFault::CaAsServer
            }
            _ => TlsFault::Other,
        }
    }

    /// The client settings: the system roots and the CA bundle of the connection.
    fn config(roots: &Roots) -> Option<rustls::ClientConfig> {
        let store = roots.store()?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .ok()
            .map(|builder| builder.with_root_certificates(store).with_no_client_auth())
    }
}
