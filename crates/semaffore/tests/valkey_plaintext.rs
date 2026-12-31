//! A Valkey password on a connection without TLS is warned about once, and the connection is taken.
#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::LogBuffer;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore::wire::from_bootstrap;
use semaffore_config::{Bootstrap, Overrides};

/// The password of the connection, base64.
const ENCODED_WORD: &str = "c3RvcmUtcGFzc3dvcmQ=";
const WARNING: &str = "password is sent without TLS";

struct PasswordWithoutCase {
    connection: &'static str,
    exporter: bool,
    want: usize,
}

#[rstest]
#[case::password_no_tls_block(PasswordWithoutCase {
    connection: ", password: {fromEnv: STORE_WORD}",
    exporter: false,
    want: 1,
})]
#[case::user_and_password_tls_off(PasswordWithoutCase {
    connection: ", username: relay, password: {fromEnv: STORE_WORD}, tls: {enable: false}",
    exporter: false,
    want: 1,
})]
#[case::also_used_by_an_exporter(PasswordWithoutCase {
    connection: ", password: {fromEnv: STORE_WORD}",
    exporter: true,
    want: 1,
})]
#[case::password_over_tls(PasswordWithoutCase {
    connection: ", password: {fromEnv: STORE_WORD}, tls: {enable: true}",
    exporter: false,
    want: 0,
})]
#[case::no_password(PasswordWithoutCase { connection: "", exporter: false, want: 0 })]
#[tokio::test]
async fn a_password_without_tls_is_warned_about_once(#[case] case: PasswordWithoutCase) {
    let password = String::from_utf8(STANDARD.decode(ENCODED_WORD).unwrap()).unwrap();
    let given = password.clone();
    let var = move |name: &str| (name == "STORE_WORD").then(|| given.clone());
    let root = tempfile::tempdir().unwrap();
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let exporter = if case.exporter {
        "exporters:\n  usage: {kind: valkey, connection: seg-store, eventType: usage}\n"
    } else {
        ""
    };
    let text = format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: '{}'}}\n  \
         seg-store: {{type: valkey, addresses: ['127.0.0.1:1']{}}}\n\
         flags: {{sources: [{{connection: fs, key: a.json}}]}}\n{exporter}",
        root.path().display(),
        case.connection,
    );
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap();
    let built = from_bootstrap(&bootstrap, &var, None).await;
    assert!(built.is_ok());

    let logged = log.text();
    let warnings: Vec<&str> = logged.lines().filter(|l| l.contains(WARNING)).collect();
    assert_eq!(warnings.len(), case.want, "{logged}");
    for line in warnings {
        assert!(line.contains("connection=seg-store"), "{line}");
        assert!(!line.contains("127.0.0.1"), "{line}");
        assert!(!line.contains("relay"), "{line}");
    }
    assert!(!logged.contains(&password), "{logged}");
}
