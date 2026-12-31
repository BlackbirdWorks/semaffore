//! What each kind of connection says its adapter can be used for.

use rstest::rstest;
use semaffore_config::Serves;

#[rstest]
#[case::file("{type: file, path: flags}", Some(Serves { flags: true }))]
#[case::s3("{type: s3, region: eu-west-1, bucket: flags}", Some(Serves { flags: true }))]
#[case::valkey("{type: valkey, addresses: [\"localhost:6379\"]}", Some(Serves { flags: false }))]
#[case::a_type_with_no_adapter("{type: redis, addresses: [\"localhost:6379\"]}", None)]
fn each_kind_says_whether_flags_are_read_from_it(
    #[case] connection: &str,
    #[case] want: Option<Serves>,
) {
    let yaml = format!(
        "version: 2\nconnections:\n  local: {{type: file, path: flags}}\n  asked: {connection}\nflagSets:\n  sources:\n    - {{connection: local, prefix: flagsets/}}\n"
    );
    let got =
        semaffore_testhelpers::bootstrap(&yaml).map(|boot| boot.connections["asked"].serves());
    assert_eq!(got.ok(), Some(want));
}
