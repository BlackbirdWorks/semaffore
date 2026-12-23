//! The keys of a `credentials` block that depend on its type.

use semaffore_config::Bootstrap;

// Go `connection.Credentials`: `stsEndpoint` is the token service of `assumeRole` and `webIdentity`, an HTTP URL
#[test]
fn sts_endpoint_is_an_http_url_of_the_types_that_ask_the_token_service() {
    struct Case {
        name: &'static str,
        credentials: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "an assumed role",
            credentials: "{type: assumeRole, roleArn: r, stsEndpoint: 'https://sts.example.com'}",
            want: true,
        },
        Case {
            name: "web identity",
            credentials: "{type: webIdentity, roleArn: r, tokenFile: t, stsEndpoint: 'http://h:1'}",
            want: true,
        },
        Case {
            name: "not a URL",
            credentials: "{type: assumeRole, roleArn: r, stsEndpoint: sts.example.com}",
            want: false,
        },
        Case {
            name: "the chain asks no token service of its own",
            credentials: "{type: chain, stsEndpoint: 'https://sts.example.com'}",
            want: false,
        },
    ];
    for case in cases {
        let yaml = format!(
            "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
             credentials: {}\nflags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n",
            case.credentials
        );
        assert_eq!(
            Bootstrap::from_yaml(&yaml).is_ok(),
            case.want,
            "{}",
            case.name
        );
    }
}
