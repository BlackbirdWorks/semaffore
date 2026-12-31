//! What `ValkeyStore` refuses of a connection before it dials. No server; the methods that need one have their tables
//! in `tests/valkey/store.rs`.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Connection, ValkeyConnection};
use semaffore_valkey::{GlideOptions, ValkeyStore};

/// The one Valkey connection `v` of a bootstrap, with these keys.
fn connection(keys: &str) -> ValkeyConnection {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, {keys}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

fn options(cluster: bool, read_only_endpoint: bool) -> GlideOptions {
    GlideOptions {
        cluster,
        read_only_endpoint,
        ..GlideOptions::default()
    }
}

const PLAIN: &str = "addresses: [\"127.0.0.1:6379\"]";
const NAMED: &str =
    "addresses: [\"127.0.0.1:6379\"], tls: {enable: true, serverName: cache.example.internal}";

/// The first refusal, by a word of it.
#[rstest]
#[case::plain(PLAIN, false, false, None)]
#[case::read_only_in_a_cluster(PLAIN, true, true, Some("read-only endpoint"))]
#[case::read_only_alone(PLAIN, false, true, None)]
#[case::a_server_name(NAMED, false, false, Some("tls.serverName"))]
#[case::the_first_of_two(NAMED, true, true, Some("read-only endpoint"))]
fn rules(
    #[case] keys: &str,
    #[case] cluster: bool,
    #[case] read_only: bool,
    #[case] want: Option<&str>,
) {
    let got = ValkeyStore::rules("v", &connection(keys), &options(cluster, read_only));
    let text = got.err().map(|err| err.to_string());
    assert_eq!(text.is_some(), want.is_some(), "{text:?}");
    assert!(
        text.unwrap_or_default().contains(want.unwrap_or_default()),
        "{want:?}"
    );
}

/// Every refusal, in order.
#[rstest]
#[case::none(PLAIN, false, &[])]
#[case::one(NAMED, false, &["tls.serverName"])]
#[case::both(NAMED, true, &["read-only endpoint", "tls.serverName"])]
fn faults(#[case] keys: &str, #[case] read_only_cluster: bool, #[case] want: &[&str]) {
    let options = options(read_only_cluster, read_only_cluster);
    let got = ValkeyStore::faults("v", &connection(keys), &options);
    assert_eq!(got.len(), want.len(), "{got:?}");
    for (fault, word) in got.iter().zip(want) {
        assert!(fault.to_string().contains(word), "{fault}");
    }
}
