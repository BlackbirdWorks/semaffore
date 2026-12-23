//! What each kind of connection says its adapter can be used for.

use semaffore_config::Serves;

#[test]
fn each_kind_says_whether_flags_are_read_from_it() {
    struct Case {
        name: &'static str,
        connection: &'static str,
        want: Option<Serves>,
    }
    let cases = [
        Case {
            name: "file",
            connection: "{type: file, path: flags}",
            want: Some(Serves { flags: true }),
        },
        Case {
            name: "s3",
            connection: "{type: s3, region: eu-west-1, bucket: flags}",
            want: Some(Serves { flags: true }),
        },
        Case {
            name: "valkey",
            connection: "{type: valkey, addresses: [\"localhost:6379\"]}",
            want: Some(Serves { flags: false }),
        },
        Case {
            name: "a type with no adapter",
            connection: "{type: redis, addresses: [\"localhost:6379\"]}",
            want: None,
        },
    ];
    for case in cases {
        let yaml = format!(
            "version: 2\nconnections:\n  local: {{type: file, path: flags}}\n  asked: {}\nflagSets:\n  sources:\n    - {{connection: local, prefix: flagsets/}}\n",
            case.connection
        );
        let got =
            semaffore_testhelpers::bootstrap(&yaml).map(|boot| boot.connections["asked"].serves());
        assert_eq!(got.ok(), Some(case.want), "{}", case.name);
    }
}
