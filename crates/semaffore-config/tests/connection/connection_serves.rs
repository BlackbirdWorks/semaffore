//! What each kind of connection says its adapter can be used for.

use rstest::rstest;
use semaffore_config::{SegmentsDocument, Serves};

#[rstest]
#[case::file("{type: file, path: flags}", Some(Serves { flags: true }))]
#[case::s3("{type: s3, region: eu-west-1, bucket: flags}", Some(Serves { flags: true }))]
#[case::valkey("{type: valkey, addresses: [\"localhost:6379\"]}", Some(Serves { flags: false }))]
#[case::a_type_with_no_adapter("{type: redis, addresses: [\"localhost:6379\"]}", None)]
fn serves(#[case] connection: &str, #[case] want: Option<Serves>) {
    let yaml = format!(
        "version: 2\nconnections:\n  local: {{type: file, path: flags}}\n  asked: {connection}\nflagSets:\n  sources:\n    - {{connection: local, prefix: flagsets/}}\n"
    );
    let got =
        semaffore_testhelpers::bootstrap(&yaml).map(|boot| boot.connections["asked"].serves());
    assert_eq!(got.ok(), Some(want));
}

#[rstest]
#[case::redis_takes_every_definition("redis", "mode: lookup", true)]
#[case::redis_with_a_key("redis", "key: k", true)]
#[case::dynamodb_without_a_key("dynamodb", "mode: lookup", true)]
#[case::dynamodb_with_a_key("dynamodb", "key: k", false)]
#[case::mongodb_snapshot("mongodb", "mode: snapshot", true)]
#[case::mongodb_is_snapshot_by_default("mongodb", "key: k", true)]
#[case::mongodb_lookup("mongodb", "mode: lookup", false)]
#[case::another_kind("http", "mode: snapshot", false)]
fn semaphore_serves(#[case] kind: &str, #[case] setting: &str, #[case] want: bool) {
    let text = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments: [{{name: beta, connection: c, {setting}}}]\n"
    );
    let read = SegmentsDocument::from_yaml_noting(&text)
        .map(|(document, _)| semaffore_config::semaphore_serves(kind, &document.segments[0]));
    assert_eq!(read.map_err(|error| error.to_string()), Ok(want));
}
