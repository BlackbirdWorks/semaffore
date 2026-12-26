//! Aliases and dates as the Go readers take them. Each expected result was taken from a run of semaphore's reader on
//! the same text (`flagspec.UnmarshalFlags`, `flagsource.DecodeSetFile`, `bootstrap.Parse`).

#![cfg(test)]

use semaffore_config::{ConfigError, SetFile};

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
            semaffore_testhelpers::flags(&text).is_ok()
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

/// Each pair of rows stands on the two sides of the count where semaphore starts to refuse: one decode too many or too
/// few for each use of the anchored rule moves it.
#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_rule_used_through_aliases_counts_as_in_semaphore() {
    struct Case {
        name: &'static str,
        input: (&'static str, usize),
        want: bool,
    }
    let case = |name, input, want| Case { name, input, want };
    let disabled = "{disable: &d true, variation: a}, &r {disable: *d, variation: a}";
    let shares = "&r {percentage: {a: &n 0, b: *n, c: 100}}";
    let keys = "{&k variation : a}, &r {*k : a}";
    let cases = [
        case(
            "an aliased bool, under the ratio",
            (disabled, 132_000),
            true,
        ),
        case("an aliased bool, over it", (disabled, 134_000), false),
        case("an aliased float, under the ratio", (shares, 66_000), true),
        case("an aliased float, over it", (shares, 67_000), false),
        case("an aliased key, under the ratio", (keys, 232_000), true),
        case("an aliased key, over it", (keys, 234_000), false),
    ];
    for Case { name, input, want } in cases {
        let (rules, count) = input;
        let text = format!(
            "f:\n  variations: {{a: 1, b: 2, c: 3}}\n  targeting: [{rules}, {}]\n  defaultRule: {{variation: a}}\n",
            vec!["*r"; count].join(", ")
        );
        assert_eq!(semaffore_testhelpers::flags(&text).is_ok(), want, "{name}");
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
        assert_eq!(
            semaffore_testhelpers::bootstrap(&text).is_ok(),
            want,
            "{name}"
        );
    }
    let cache = "version: 2\ncacheDir: 2024-01-01\nconnections:\n  c: {type: file, path: /tmp}\nflags:\n  sources:\n    - {connection: c, key: a.yaml}\n";
    let got = semaffore_testhelpers::bootstrap(cache);
    assert!(
        matches!(got, Err(ConfigError::Yaml(_))),
        "a date as cacheDir: {got:?}"
    );
}

/// No list or an empty list reads as no keys. A null or empty entry refuses the file, as in semaphore.
#[test]
fn the_forms_of_api_keys_and_the_keys_they_give() {
    struct Case {
        input: &'static str,
        want: Option<&'static [&'static str]>,
    }
    let case = |input, want| Case { input, want };
    let cases = [
        case("name: x\n", Some(&[][..])),
        case("apiKeys:\n", Some(&[])),
        case("apiKeys: null\n", Some(&[])),
        case("apiKeys: ~\n", Some(&[])),
        case("apiKeys: []\n", Some(&[])),
        case("apiKeys: [a]\n", Some(&["a"])),
        case("apiKeys: [~]\n", None),
        case("apiKeys: [null]\n", None),
        case("apiKeys: [null,]\n", None),
        case("apiKeys:\n  -\n", None),
        case("apiKeys: [!!null \"\"]\n", None),
        case("apiKeys: [\"\"]\n", None),
        case("apiKeys: [~, a]\n", None),
        case("apiKeys: [a, ~]\n", None),
    ];
    for case in cases {
        let got = SetFile::from_yaml(case.input).map(|file| {
            file.api_keys
                .iter()
                .map(|key| key.expose().to_owned())
                .collect::<Vec<_>>()
        });
        let want = case
            .want
            .map(|keys| keys.iter().map(|&key| key.to_owned()).collect());
        assert_eq!(got.ok(), want, "{:?}", case.input);
    }
}

/// A file with a repeated key and a bad `apiKeys` or `public` value: which of the two semaphore v1.15.0 names
/// (`DecodeSetFile`). `yaml.v3` sees a repeated key of the file itself before it reads a field; one further down does
/// not stop the reading, or is never read, so the fault of the key settings is the answer.
#[test]
fn a_repeated_key_and_a_bad_key_setting_give_the_fault_that_semaphore_names() {
    struct Case {
        name: &'static str,
        input: &'static str,
        keys: bool,
    }
    let case = |name, input, keys| Case { name, input, keys };
    let cases = [
        case(
            "in an unknown field",
            "x: {a: 1, a: 2}\napiKeys: [~]\n",
            true,
        ),
        case(
            "in an unknown field, public",
            "x: {a: 1, a: 2}\npublic: 3\n",
            true,
        ),
        case(
            "in an entry before",
            "flags: [{key: a, key: b}]\napiKeys: [~]\n",
            true,
        ),
        case(
            "in an entry after",
            "apiKeys: [~]\nflags: [{key: a, key: b}]\n",
            true,
        ),
        case(
            "flags as a map",
            "flags: {a: 1, a: 2}\napiKeys: [~]\n",
            true,
        ),
        case(
            "of the file before",
            "name: a\nname: b\napiKeys: [~]\n",
            false,
        ),
        case(
            "of the file after",
            "apiKeys: [~]\nname: a\nname: b\n",
            false,
        ),
        case("apiKeys itself", "apiKeys: [a]\napiKeys: [~]\n", false),
    ];
    for Case { name, input, keys } in cases {
        let got = SetFile::from_yaml(input);
        assert!(got.is_err(), "{name}");
        assert_eq!(
            matches!(got, Err(ConfigError::SetFileKeys { .. })),
            keys,
            "{name}: {got:?}"
        );
    }
}

const BOOTSTRAP: &str = "version: 2\nconnections:\n  c: {type: file, path: /d}\nflagSets:\n  sources: [{connection: c, prefix: p/}]\n";

/// The keys of the enrichment and the text of each value, or `None` for a file that is refused.
fn enrichment(block: &str) -> Option<String> {
    let text = format!("{BOOTSTRAP}evaluation:\n  contextEnrichment: {block}\n");
    let file = semaffore_testhelpers::bootstrap(&text).ok()?;
    let entries: Vec<String> = file
        .evaluation
        .context_enrichment
        .iter()
        .map(|(key, value)| format!("{key}={}", value.as_str().unwrap_or("?")))
        .collect();
    Some(entries.join(" "))
}

#[test]
fn a_key_of_a_free_form_map_is_taken_as_in_semaphore() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: Option<&'static str>,
    }
    let case = |name, input, want| Case { name, input, want };
    let cases = [
        case("a number", "{1: a}", Some("1=a")),
        case("a hex number keeps its text", "{0x10: a}", Some("0x10=a")),
        case("a fraction", "{1.5: a}", Some("1.5=a")),
        case("a bool", "{true: a}", Some("true=a")),
        case("a date", "{2024-01-01: a}", Some("2024-01-01=a")),
        case("a tag of the file", "{!own k: a}", Some("k=a")),
        case("a null key is left out", "{~: a, b: c}", Some("b=c")),
        case("a quoted null is a key", "{\"~\": a}", Some("~=a")),
        case(
            "the value of a null key is checked",
            "{~: 2024-01-01}",
            None,
        ),
        case("a number and its text", "{1: a, \"1\": b}", None),
        case("a number inside a value", "{m: {1: a}}", None),
    ];
    for Case { name, input, want } in cases {
        assert_eq!(enrichment(input).as_deref(), want, "{name}");
    }
}

#[test]
fn a_date_in_the_enrichment_is_refused_as_in_semaphore() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: Option<&'static str>,
    }
    let case = |name, input, want| Case { name, input, want };
    let cases = [
        case("a date", "{since: 2024-01-01}", None),
        case("a date and time", "{since: 2024-01-01T10:00:00Z}", None),
        case(
            "a date and time with a run of spaces",
            "{since: 2024-01-01   10:00:00}",
            None,
        ),
        case("a tagged date", "{since: !!timestamp 2024-01-01}", None),
        case("a date in a list", "{m: [2024-01-01]}", None),
        case("a date in a map", "{m: {d: 2024-01-01}}", None),
        case(
            "a quoted date",
            "{since: \"2024-01-01\"}",
            Some("since=2024-01-01"),
        ),
        case(
            "a date tagged as text",
            "{since: !!str 2024-01-01}",
            Some("since=2024-01-01"),
        ),
    ];
    for Case { name, input, want } in cases {
        assert_eq!(enrichment(input).as_deref(), want, "{name}");
    }
}

/// The first look at the file, which only picks out keys, takes what the typed reading takes.
#[test]
fn a_key_that_is_not_text_does_not_stop_the_first_look() {
    struct Case {
        name: &'static str,
        input: &'static str,
    }
    let case = |name, input| Case { name, input };
    let cases = [
        case(
            "headers of an exporter with no adapter",
            "exporters:\n  w: {kind: webhook, endpointUrl: {fromEnv: U}, headers: {1: {fromEnv: U}}}\n",
        ),
        case(
            "meta of a notifier",
            "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: U}, meta: {1: a}}\n",
        ),
    ];
    for Case { name, input } in cases {
        let read = semaffore_testhelpers::bootstrap(&format!("{BOOTSTRAP}{input}"));
        assert!(read.is_ok(), "{name}: {read:?}");
    }
}
