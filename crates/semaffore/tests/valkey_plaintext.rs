//! A Valkey password on a connection without TLS is warned about once, and the connection is taken.
#![cfg(test)]

use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore::wire::from_bootstrap;
use semaffore_config::{Bootstrap, Overrides};
use tracing_subscriber::fmt::MakeWriter;

/// The password of the connection, base64.
const PASSWORD: &str = "c3RvcmUtcGFzc3dvcmQ=";
const WARNING: &str = "password is sent without TLS";

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Log {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

#[tokio::test]
async fn a_password_without_tls_is_warned_about_once() {
    struct Case {
        name: &'static str,
        connection: &'static str,
        exporter: bool,
        want: usize,
    }
    let cases = [
        Case {
            name: "password, no tls block",
            connection: ", password: {fromEnv: PASS}",
            exporter: false,
            want: 1,
        },
        Case {
            name: "user and password, tls off",
            connection: ", username: relay, password: {fromEnv: PASS}, tls: {enable: false}",
            exporter: false,
            want: 1,
        },
        Case {
            name: "also used by an exporter",
            connection: ", password: {fromEnv: PASS}",
            exporter: true,
            want: 1,
        },
        Case {
            name: "password over tls",
            connection: ", password: {fromEnv: PASS}, tls: {enable: true}",
            exporter: false,
            want: 0,
        },
        Case {
            name: "no password",
            connection: "",
            exporter: false,
            want: 0,
        },
    ];
    let password = String::from_utf8(STANDARD.decode(PASSWORD).unwrap()).unwrap();
    let given = password.clone();
    let var = move |name: &str| (name == "PASS").then(|| given.clone());
    let root = tempfile::tempdir().unwrap();
    let log = Log::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    for case in cases {
        log.0.lock().unwrap().clear();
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
        assert!(built.is_ok(), "{}", case.name);

        let logged = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
        let warnings: Vec<&str> = logged.lines().filter(|l| l.contains(WARNING)).collect();
        assert_eq!(warnings.len(), case.want, "{}: {logged}", case.name);
        for line in warnings {
            assert!(
                line.contains("connection=seg-store"),
                "{}: {line}",
                case.name
            );
            assert!(!line.contains("127.0.0.1"), "{}: {line}", case.name);
            assert!(!line.contains("relay"), "{}: {line}", case.name);
        }
        assert!(!logged.contains(&password), "{}: {logged}", case.name);
    }
}
