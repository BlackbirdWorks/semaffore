//! What the start says that a check is compared with.

use super::BOOTSTRAP;
use super::run;
use semaffore::app;
use semaffore::wire::from_bootstrap;
use semaffore::wire::offline_rules;
use semaffore_config::Bootstrap;
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::write_file;
use std::sync::Arc;

/// The start log names an allocator only when the program says which one it runs on: a caller of `run_with` chose its
/// own, which the relay cannot see.
#[tokio::test]
async fn the_start_names_an_allocator_only_when_it_is_told_one() {
    // taken, so each start ends at its listener
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bootstrap.yaml");
    let server = format!("server:\n  listeners:\n    - {{name: api, address: \"{address}\"}}\n");
    std::fs::write(&file, format!("{BOOTSTRAP}{server}")).unwrap();
    let (overrides, variables) = (Overrides::default(), Variables::default());
    for (name, allocator, want) in [
        ("a caller of the library", None, 0),
        ("the binary", Some("system"), 1),
    ] {
        let logs = semaffore_testhelpers::capture_logs();
        let var = Arc::new(|_: &str| None);
        let result = match allocator {
            None => Box::pin(app::run_with(&file, &overrides, &variables, var)).await,
            Some(allocator) => {
                Box::pin(app::run_announcing(
                    &mut app::Program {
                        allocator: Some(allocator),
                        log: None,
                        second_signal: false,
                        stopping: None,
                    },
                    &file,
                    &overrides,
                    &variables,
                    var,
                ))
                .await
            }
        };
        assert!(
            matches!(result, Err(app::RunError::Listen { role: "main", .. })),
            "{name}: {result:?}"
        );
        assert_eq!(logs.lines_with("memory allocator"), want, "{name}");
    }
}

/// The certificate that is served is the only one generated, so its fingerprint is the only one in the log.
#[tokio::test]
async fn the_start_logs_the_fingerprint_of_the_served_certificate_once() {
    let logs = semaffore_testhelpers::capture_logs();
    let text = format!(
        "{BOOTSTRAP}server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:1\", tls: {{}}}}\n"
    );
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap();
    // the two calls of the start
    offline_rules(&bootstrap).await.unwrap();
    from_bootstrap(&bootstrap, &|_| None, None).await.unwrap();
    assert_eq!(logs.lines_with("fingerprint_sha256"), 1, "{}", logs.text());

    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap()]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(!format!("{}{}", ran.out, ran.err).contains("fingerprint"));
}
