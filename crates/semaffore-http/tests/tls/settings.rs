//! The values of the TLS settings: `Redacted`, `SelfSignedSpec` and `CertRegistry`.

use rstest::rstest;
use semaffore_http::{CertOrigin, CertRegistry, ListenerInfo, Redacted, SelfSignedSpec};

#[rstest]
#[case::text(b"plain words".to_vec())]
#[case::empty(Vec::new())]
fn redacted_new(#[case] pem: Vec<u8>) {
    let got = format!("{:?}", Redacted::new(pem));
    assert_eq!(got, "Redacted(..)");
}

#[rstest]
#[case::nothing_named("", &[], None, true)]
#[case::names_and_addresses("127.0.0.1", &["relay.test", "::1"], Some("relay"), true)]
#[case::a_host_that_is_no_ascii("", &["r\u{e9}lay.test"], None, false)]
#[case::a_hostname_that_is_no_ascii_is_left_out("", &[], Some("r\u{e9}lay"), true)]
fn self_signed_spec_check(
    #[case] bind_host: &str,
    #[case] hosts: &[&str],
    #[case] hostname: Option<&str>,
    #[case] ok: bool,
) {
    let spec = SelfSignedSpec {
        bind_host: bind_host.to_owned(),
        hosts: hosts.iter().map(ToString::to_string).collect(),
        hostname: hostname.map(ToOwned::to_owned),
    };
    assert_eq!(spec.check().is_ok(), ok);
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
