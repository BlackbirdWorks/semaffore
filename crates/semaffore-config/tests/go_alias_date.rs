//! Aliases and dates as the Go readers take them. Each expected result was taken from a run of semaphore's reader on
//! the same text (`flagspec.UnmarshalFlags`, `flagsource.DecodeSetFile`, `bootstrap.Parse`).

#![cfg(test)]

use semaffore_config::{Bootstrap, ConfigError, Flags, SetFile};

fn aliases(count: usize) -> String {
    vec!["*x"; count].join(", ")
}

#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn aliases_count_against_the_ratio_as_in_semaphore() {
    struct Case {
        name: &'static str,
        input: (&'static str, usize),
        want: bool,
    }
    let case = |name, input, want| Case { name, input, want };
    let cases = [
        case("400 aliases of a list", ("list", 400), true),
        case("60,000 aliases of a list", ("list", 60_000), true),
        case("80,000 aliases of a list", ("list", 80_000), false),
        case("99,000 aliases of a number", ("number", 99_000), true),
        case("500 keys that are aliases", ("keys", 500), true),
        case("100,000 keys that are aliases", ("keys", 100_000), true),
    ];
    for Case { name, input, want } in cases {
        let (kind, count) = input;
        let flags = |value: &str| {
            let text = format!(
                "f:\n  variations:\n    a: &x {value}\n    b: [{}]\n  defaultRule: {{variation: a}}\n",
                aliases(count)
            );
            Flags::from_yaml(&text).is_ok()
        };
        let got = match kind {
            "list" => flags("[1,2,3,4,5,6,7,8,9]"),
            "number" => flags("1"),
            _ => SetFile::from_yaml(&format!("name: a\napiKeys: [&x k, {}]\n", aliases(count)))
                .is_ok(),
        };
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn a_date_of_the_bootstrap_file_is_no_string() {
    struct Case {
        name: &'static str,
        input: (&'static str, &'static str),
        want: bool,
    }
    let case = |name, input, want| Case { name, input, want };
    let file = "type: file";
    let s3 = "type: s3, bucket: b, region: r";
    let cases = [
        case("a path", (file, "path: /tmp"), true),
        case("a date as a path", (file, "path: 2024-01-01"), false),
        case(
            "a tagged date as a path",
            (file, "path: !!timestamp 2024-01-01"),
            false,
        ),
        case("a date as text", (file, "path: !!str 2024-01-01"), true),
        case("a quoted date", (file, "path: '2024-01-01'"), true),
        case(
            "a date in a client block",
            (s3, "client: {appID: 2024-01-01}"),
            false,
        ),
    ];
    for Case { name, input, want } in cases {
        let text = format!(
            "version: 2\nconnections:\n  c: {{{}, {}}}\nflags:\n  sources:\n    - {{connection: c, key: a.yaml}}\n",
            input.0, input.1
        );
        assert_eq!(Bootstrap::from_yaml(&text).is_ok(), want, "{name}");
    }
    let cache = "version: 2\ncacheDir: 2024-01-01\nconnections:\n  c: {type: file, path: /tmp}\nflags:\n  sources:\n    - {connection: c, key: a.yaml}\n";
    let got = Bootstrap::from_yaml(cache);
    assert!(
        matches!(got, Err(ConfigError::Yaml(_))),
        "a date as cacheDir: {got:?}"
    );
}

/// Each of these is a list of strings without an entry, so a flag set that is public, in both readers.
#[test]
fn the_forms_of_api_keys_that_make_a_set_public() {
    let cases = [
        "name: x\n",
        "apiKeys:\n",
        "apiKeys: null\n",
        "apiKeys: []\n",
        "apiKeys: [~]\n",
        "apiKeys: [null]\n",
        "apiKeys: [null,]\n",
        "apiKeys:\n  -\n",
        "apiKeys: [!!null \"\"]\n",
    ];
    for input in cases {
        let got = SetFile::from_yaml(input).map(|file| file.api_keys.len());
        assert_eq!(got.ok(), Some(0), "{input:?}");
    }
    let empty = SetFile::from_yaml("apiKeys: [\"\"]\n").map(|file| file.api_keys.len());
    assert_eq!(
        empty.ok(),
        Some(1),
        "an empty text is a key, which the relay refuses"
    );
}
