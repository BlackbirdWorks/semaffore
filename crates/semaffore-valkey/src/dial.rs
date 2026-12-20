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
//! | TLS handshake (only when `tls.enable`) | a `rustls::Error` in the chain, or `io::ErrorKind::InvalidData` | `tls` |
//! | TLS handshake | no answer in the bound, or `io::ErrorKind::TimedOut` | `timeout` |
//! | TLS handshake | any other kind | `other` |
//! | all steps pass | the client failed for another reason | none (the class stays `timeout`) |

use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use semaffore_core::poll::Class;
use tokio::net::TcpStream;

/// What the relay dials, kept from the connection settings.
pub struct Dial {
    host: String,
    port: u16,
    tls: bool,
    ca: Option<Vec<u8>>,
    /// The bound of the whole dial.
    bound: Duration,
}

impl Dial {
    /// The dial of the first of `addresses`.
    #[must_use]
    pub fn of(
        addresses: &[(String, u16)],
        tls: bool,
        ca: Option<&[u8]>,
        bound: Duration,
    ) -> Option<Self> {
        addresses.first().map(|(host, port)| Self {
            host: host.clone(),
            port: *port,
            tls,
            ca: ca.map(<[u8]>::to_vec),
            bound,
        })
    }

    /// The class of the failure to make the connection, `None` when every step passes.
    pub async fn class(&self) -> Option<Class> {
        // one deadline for the three steps: the whole dial is bounded by the connect timeout
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(self.bound).unwrap_or(now);
        let Ok(resolved) = tokio::time::timeout_at(
            deadline,
            tokio::net::lookup_host((self.host.as_str(), self.port)),
        )
        .await
        else {
            return Some(Class::Dns);
        };
        let Some(address) = resolved.ok().and_then(|mut found| found.next()) else {
            return Some(Class::Dns);
        };
        let stream = match tokio::time::timeout_at(deadline, TcpStream::connect(address)).await {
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
        if !self.tls {
            return None;
        }
        let name = ServerName::try_from(self.host.clone()).ok()?;
        let connector = tokio_rustls::TlsConnector::from(Arc::new(self.config()?));
        match tokio::time::timeout_at(deadline, connector.connect(name, stream)).await {
            Err(_) => Some(Class::Timeout),
            Ok(Ok(_)) => None,
            Ok(Err(err)) => Some(Self::handshake_class(&err)),
        }
    }

    fn handshake_class(err: &std::io::Error) -> Class {
        let typed = err
            .get_ref()
            .is_some_and(<dyn std::error::Error + Send + Sync>::is::<rustls::Error>);
        match err.kind() {
            _ if typed => Class::Tls,
            std::io::ErrorKind::InvalidData => Class::Tls,
            std::io::ErrorKind::TimedOut => Class::Timeout,
            _ => Class::Other,
        }
    }

    /// The client settings: the CA bundle of the connection, else the roots of the system.
    fn config(&self) -> Option<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        match &self.ca {
            Some(pem) => {
                for cert in CertificateDer::pem_slice_iter(pem).flatten() {
                    roots.add(cert).ok()?;
                }
            }
            None => {
                for cert in rustls_native_certs::load_native_certs().certs {
                    // a root the store does not take is left out, as a client does
                    drop(roots.add(cert));
                }
            }
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .ok()
            .map(|builder| builder.with_root_certificates(roots).with_no_client_auth())
    }
}
