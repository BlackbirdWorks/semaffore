//! The values of the TLS settings (`Redacted`, `SelfSignedSpec`, `CertRegistry`) and the `Identity` made of them.

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;

use rstest::rstest;
use semaffore_http::{
    CertOrigin, CertRegistry, CertSource, Identity, ListenerInfo, PairFault, Redacted,
    SelfSignedSpec, TlsError, TlsSettings,
};
use semaffore_testhelpers::{FixedClock, ManualWaiter};

#[rstest]
#[case::text(b"plain words".to_vec())]
#[case::empty(Vec::new())]
fn redacted_new(#[case] pem: Vec<u8>) {
    let got = format!("{:?}", Redacted::new(pem));
    assert_eq!(got, "Redacted(..)");
}

#[rstest]
#[case::nothing_named("", &[], None, Ok(()))]
#[case::names_and_addresses("127.0.0.1", &["relay.test", "::1"], Some("relay"), Ok(()))]
#[case::a_host_that_is_no_ascii("", &["r\u{e9}lay.test"], None, Err("name"))]
#[case::a_hostname_that_is_no_ascii_is_left_out("", &[], Some("r\u{e9}lay"), Ok(()))]
fn self_signed_spec_check(
    #[case] bind_host: &str,
    #[case] hosts: &[&str],
    #[case] hostname: Option<&str>,
    #[case] want: Result<(), &str>,
) {
    let spec = SelfSignedSpec {
        bind_host: bind_host.to_owned(),
        hosts: hosts.iter().map(ToString::to_string).collect(),
        hostname: hostname.map(ToOwned::to_owned),
    };
    let got = spec.check().map_err(|error| match error {
        TlsError::Generate(why) => why,
        _ => "another error",
    });
    assert_eq!(got, want);
}

fn info(name: &str, fingerprint: &str) -> ListenerInfo {
    ListenerInfo {
        not_before: String::new(),
        not_after: String::new(),
        name: name.to_owned(),
        source: CertOrigin::SelfSigned,
        fingerprint: fingerprint.to_owned(),
        certificate: String::new(),
        names: None,
    }
}

#[rstest]
#[case::one_listener(&[("api", "a")], &[("api", "a")])]
#[case::listeners_in_the_order_of_their_names(&[("ops", "b"), ("api", "a")], &[("api", "a"), ("ops", "b")])]
#[case::a_listener_set_again_is_replaced(&[("api", "a"), ("api", "b")], &[("api", "b")])]
fn cert_registry_set(#[case] set: &[(&str, &str)], #[case] want: &[(&str, &str)]) {
    let registry = CertRegistry::default();
    for (name, fingerprint) in set {
        registry.set(&info(name, fingerprint));
    }
    let want: Vec<_> = want.iter().map(|(name, mark)| info(name, mark)).collect();
    assert_eq!(registry.snapshot(), want);
}

#[rstest]
#[case::nothing_set(0)]
#[case::one_set(1)]
fn cert_registry_snapshot(#[case] count: usize) {
    let registry = CertRegistry::default();
    (0..count).for_each(|_| registry.set(&info("api", "a")));
    let taken = registry.snapshot();
    registry.set(&info("ops", "b"));
    assert_eq!(taken.len(), count);
    assert_eq!(registry.snapshot().len(), count.saturating_add(1));
}

async fn loaded(source: CertSource, http2: bool) -> Result<Identity, TlsError> {
    let settings = TlsSettings {
        name: "api".to_owned(),
        source,
        min_tls13: false,
        http2,
    };
    let clock = Arc::new(FixedClock::epoch());
    Identity::load(settings, Arc::new(CertRegistry::default()), clock).await
}

fn missing_files() -> CertSource {
    CertSource::Files {
        cert_file: "no-such-certificate".into(),
        key_file: "no-such-key".into(),
    }
}

fn not_a_pair() -> CertSource {
    CertSource::Pem {
        cert: b"plain words".to_vec(),
        key: Redacted::new(b"plain words".to_vec()),
    }
}

fn outcome(loaded: &Result<Identity, TlsError>) -> &'static str {
    match loaded {
        Ok(_) => "loaded",
        Err(TlsError::Read {
            what: "certificate",
            ..
        }) => "the certificate file is not read",
        Err(TlsError::Secrets(PairFault::NoCertificate)) => "the secrets hold no certificate",
        Err(_) => "another error",
    }
}

#[rstest]
#[case::a_self_signed_certificate(CertSource::SelfSigned(SelfSignedSpec::default()), "loaded")]
#[case::files_that_are_not_there(missing_files(), "the certificate file is not read")]
#[case::bytes_that_are_no_pair(not_a_pair(), "the secrets hold no certificate")]
#[tokio::test]
async fn identity_load(#[case] source: CertSource, #[case] want: &str) {
    assert_eq!(outcome(&loaded(source, false).await), want);
}

#[rstest]
#[case::offered(true)]
#[case::not_offered(false)]
#[tokio::test]
async fn identity_http2(#[case] http2: bool) {
    let source = CertSource::SelfSigned(SelfSignedSpec::default());
    let identity = loaded(source, http2).await.expect("identity");
    assert_eq!(identity.http2(), http2);
}

fn static_pair() -> (CertSource, Option<tempfile::TempDir>) {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a pair");
    let source = CertSource::Pem {
        cert: made.cert.pem().into_bytes(),
        key: Redacted::new(made.signing_key.serialize_pem().into_bytes()),
    };
    (source, None)
}

fn file_pair() -> (CertSource, Option<tempfile::TempDir>) {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a pair");
    let dir = tempfile::tempdir().expect("dir");
    let (cert_file, key_file) = (dir.path().join("tls.crt"), dir.path().join("tls.key"));
    std::fs::write(&cert_file, made.cert.pem()).expect("cert");
    std::fs::write(&key_file, made.signing_key.serialize_pem()).expect("pair");
    let source = CertSource::Files {
        cert_file,
        key_file,
    };
    (source, Some(dir))
}

fn generated() -> (CertSource, Option<tempfile::TempDir>) {
    (CertSource::SelfSigned(SelfSignedSpec::default()), None)
}

/// `asks`: how often the first look asks the waiter for the next one.
#[rstest]
#[case::a_pair_given_as_text_never_looks(static_pair(), 0)]
#[case::files_are_looked_at_again(file_pair(), 1)]
#[case::a_generated_certificate_is_looked_at_for_renewal(generated(), 1)]
#[tokio::test]
async fn identity_keep_fresh(
    #[case] pair: (CertSource, Option<tempfile::TempDir>),
    #[case] asks: usize,
) {
    let (source, _dir) = pair;
    let identity = loaded(source, false).await.expect("identity");
    let waiter = ManualWaiter::new();
    let interval = Duration::from_secs(7);
    assert!(
        identity
            .keep_fresh(&waiter, interval)
            .now_or_never()
            .is_none()
    );
    assert_eq!(waiter.delays(), vec![interval; asks]);
}
