//! Parity tests: real semaphore documents load into typed values.

use std::time::Duration as Std;

use semaffore_config::{
    ApiKey, ConfigError, Connection, FlagSetDocument, ScalarError, SetFile, UtcTime, require_yaml,
};

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("fixtures/", $name))
    };
}

#[test]
fn bootstrap_s3_valkey_is_typed() {
    let boot = semaffore_testhelpers::bootstrap(fixture!("bootstrap-s3-valkey.yaml")).unwrap();
    assert_eq!(boot.version, 2);
    assert_eq!(boot.connections.len(), 2);
    let Some(Connection::S3(s3)) = boot.connections.get("control") else {
        panic!("control is not s3");
    };
    assert_eq!(s3.region, "eu-west-1");
    assert_eq!(s3.bucket.as_deref(), Some("acme-flags"));
    let Some(Connection::Valkey(valkey)) = boot.connections.get("audiences") else {
        panic!("audiences is not valkey");
    };
    assert_eq!(valkey.addresses, vec!["valkey.internal:6379".to_owned()]);
    assert_eq!(valkey.lookup_timeout.unwrap().get(), Std::from_millis(100));
    assert_eq!(
        valkey.timeouts.unwrap().io.unwrap().get(),
        Std::from_secs(1)
    );
    assert!(valkey.tls.as_ref().unwrap().enable);
    assert_eq!(
        valkey.password.as_ref().unwrap().from_env.as_deref(),
        Some("VALKEY_PASSWORD")
    );
    let sets = boot.flag_sets.unwrap();
    assert_eq!(sets.poll_interval.unwrap().get(), Std::from_secs(30));
    assert_eq!(sets.sources.len(), 1);
    assert_eq!(
        sets.sources.first().unwrap().prefix.as_deref(),
        Some("flagsets/")
    );
}

#[test]
fn a_full_semaphore_bootstrap_loads_and_names_what_is_ignored() {
    let boot = semaffore_testhelpers::bootstrap(fixture!("bootstrap-full-ignored.yaml")).unwrap();
    let ignored: Vec<String> = boot.ignored.iter().map(ToString::to_string).collect();
    assert!(ignored.iter().any(|key| key == "notifiers"), "{ignored:?}");
}

#[test]
fn bootstrap_table() {
    struct Row {
        name: &'static str,
        text: &'static str,
        want: &'static str,
    }
    let rows = [
        Row {
            name: "version missing",
            text: "connections: {}\n",
            want: "missing field `version`",
        },
        Row {
            name: "wrong version",
            text: "version: 1\n",
            want: "version: version 2 required",
        },
        Row {
            name: "unknown key",
            text: "version: 2\nbogus: 1\n",
            want: "unknown field, expected one of",
        },
        Row {
            name: "http connection",
            text: "version: 2\nconnections:\n  f: {type: http, url: x}\nflags: {sources: [{connection: f, key: a.yaml}]}\n",
            want: "connections.f.type: http: not supported by semaffore",
        },
        Row {
            name: "unknown connection ref",
            text: "version: 2\nflags:\n  sources:\n    - {connection: nope, key: a.yaml}\n",
            want: "connection: not a connection of the file (name not shown)",
        },
        Row {
            name: "zero duration",
            text: "version: 2\nstartTimeout: 0s\n",
            want: "expected a positive duration",
        },
        Row {
            name: "secret with two sources",
            text: "version: 2\nauth:\n  adminKeys:\n    - {fromEnv: A, fromFile: /b}\n",
            want: "auth.adminKeys[0]: a secret takes exactly one",
        },
    ];
    for row in rows {
        let err = semaffore_testhelpers::bootstrap(row.text)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(row.want),
            "{}: got {err:?}, want {:?}",
            row.name,
            row.want
        );
    }
}

#[test]
fn plain_api_keys_and_admin_keys_work() {
    let text = "version: 2\nconnections:\n  c: {type: s3, region: r}\nflags:\n  sources:\n    - {connection: c, key: f.yaml}\n  apiKeys: [plain-one]\nauth:\n  adminKeys: [plain-admin]\n";
    let boot = semaffore_testhelpers::bootstrap(text).unwrap();
    assert_eq!(
        boot.flags.unwrap().api_keys,
        vec![ApiKey::from("plain-one".to_owned())]
    );
    assert_eq!(boot.auth.admin_keys.len(), 1);
}

#[test]
fn flags_keep_source_text_keys_and_utc_dates() {
    let flags = semaffore_testhelpers::flags(
        "on:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n123:\n  defaultRule: {variation: a}\n2024-01-01:\n  defaultRule: {variation: a}\n",
    )
    .unwrap();
    let keys: Vec<&str> = flags.0.keys().map(String::as_str).collect();
    assert_eq!(keys, vec!["123", "2024-01-01", "on"]);

    let rollouts = semaffore_testhelpers::flags(fixture!("flags-rollouts.yaml")).unwrap();
    let flag = rollouts.0.get("rollout-flag").unwrap();
    assert_eq!(flag.version.as_deref(), Some("1.2"));
    let start = flag.experimentation.unwrap().start.unwrap();
    assert_eq!(
        start.unix_nanos(),
        "2026-01-01T00:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_nanosecond()
    );
    let ramp = flag.targeting.as_ref().unwrap().first().unwrap();
    assert_eq!(ramp.query.as_deref(), Some("country eq \"FR\""));
    assert_eq!(
        ramp.progressive_rollout
            .as_ref()
            .unwrap()
            .end
            .as_ref()
            .unwrap()
            .percentage,
        Some(100.0)
    );
}

#[test]
fn quoted_strings_stay_strings() {
    let flags = semaffore_testhelpers::flags(fixture!("flags-quoted-strings.yaml")).unwrap();
    let variations = flags.0.get("quoted").unwrap().variations().unwrap();
    let values: Vec<Option<&str>> = ["a", "b", "c", "d", "e", "f"]
        .iter()
        .map(|k| variations.get(k).and_then(yaml_serde::Value::as_str))
        .collect();
    assert_eq!(
        values,
        vec![
            Some("yes"),
            Some("no"),
            Some("007"),
            Some("1e3"),
            Some("2026-01-01"),
            Some("null")
        ]
    );
}

#[test]
fn zone_less_times_are_utc() {
    let rows = [
        ("2030-01-01", "2030-01-01T00:00:00+00:00"),
        ("2030-01-01T12:00:00", "2030-01-01T12:00:00+00:00"),
        ("2030-01-01 12:00:00", "2030-01-01T12:00:00+00:00"),
        ("2030-01-01T12:00:00+02:00", "2030-01-01T10:00:00+00:00"),
        ("2030-01-01T12:00:00Z", "2030-01-01T12:00:00+00:00"),
    ];
    for (text, want) in rows {
        assert_eq!(
            text.parse::<UtcTime>().unwrap().unix_nanos(),
            want.parse::<jiff::Timestamp>().unwrap().as_nanosecond(),
            "{text}"
        );
    }
    assert!(matches!(
        "yesterday".parse::<UtcTime>(),
        Err(ScalarError::Date)
    ));
}

#[test]
fn durations_follow_go() {
    let rows = [
        ("30s", Some(30_000_u128)),
        ("1m30s", Some(90_000)),
        (".5s", Some(500)),
        ("+2h", Some(7_200_000)),
        ("100ms", Some(100)),
        ("0s", None),
        ("30", None),
        ("-1s", None),
        ("", None),
        ("1 s", None),
    ];
    for (text, want_ms) in rows {
        let got = text
            .parse::<semaffore_config::Duration>()
            .ok()
            .map(|d| d.get().as_millis());
        assert_eq!(got, want_ms, "{text:?}");
    }
}

#[test]
fn byte_sizes() {
    let rows = [
        ("4096", Some(4096)),
        ("1 MiB", Some(1 << 20)),
        ("2KiB", Some(2048)),
        ("1.5k", Some(1500)),
        ("1KB", Some(1000)),
        ("1.5KiB", Some(1536)),
        ("3 mb", Some(3_000_000)),
        ("12b", Some(12)),
        ("x", None),
        ("1.5", None),
    ];
    for (text, want) in rows {
        assert_eq!(
            text.parse::<semaffore_config::ByteSize>()
                .ok()
                .map(semaffore_config::ByteSize::bytes),
            want,
            "{text:?}"
        );
    }
}

#[test]
fn segments_files() {
    let doc =
        semaffore_testhelpers::segments_document(fixture!("segments-valkey-lookup.yaml")).unwrap();
    assert_eq!(doc.segments.len(), 2);
    let beta = doc.segments.first().unwrap();
    assert_eq!(beta.name, "beta");
    assert_eq!(beta.connection.as_deref(), Some("audiences"));
    assert_eq!(beta.lru.unwrap().ttl.unwrap().get(), Std::from_secs(60));
    assert!(
        beta.key
            .as_deref()
            .is_some_and(|k| k.starts_with("semaphore:segment:") && k.ends_with("beta}"))
    );

    let mixed = semaffore_testhelpers::segments_document(fixture!("segments-mixed.yaml")).unwrap();
    assert_eq!(
        mixed
            .segments
            .first()
            .unwrap()
            .members
            .as_ref()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        mixed
            .segments
            .get(3)
            .unwrap()
            .version
            .as_ref()
            .unwrap()
            .value
            .as_deref(),
        Some("2026-11-27")
    );

    let err =
        semaffore_testhelpers::segments_document(fixture!("invalid-segments-keys-snapshot.yaml"))
            .unwrap_err();
    assert!(
        err.to_string().contains("the keys layout is lookup-only"),
        "{err}"
    );
}

#[test]
fn flag_set_files() {
    let set = SetFile::from_yaml(fixture!("setfile-s3-valkey.yaml")).unwrap();
    assert_eq!(
        set.flags.first().unwrap().key.as_deref(),
        Some("flags/checkout.yaml")
    );
    assert_eq!(
        set.segments.first().unwrap().key.as_deref(),
        Some("segments/audiences.yaml")
    );
    assert!(matches!(
        SetFile::from_yaml("name: a\nbogus: 1\n"),
        Err(ConfigError::Yaml(_))
    ));

    let doc = FlagSetDocument::from_yaml(fixture!("flagset-document.yaml")).unwrap();
    assert_eq!(doc.flag_sets.len(), 2);
    assert_eq!(doc.flag_sets.first().unwrap().name, "checkout");
}

#[test]
fn only_yaml_is_read() {
    assert!(require_yaml("flags/a.yaml").is_ok());
    assert!(require_yaml("flags/a.YML").is_ok());
    let err = require_yaml("flags/a.json").unwrap_err();
    assert!(err.to_string().contains("not supported by semaffore"));
    assert!(matches!(
        require_yaml("flags/a.toml"),
        Err(ConfigError::NotSupported { key }) if key == "flags/a.toml (only YAML is read)"
    ));
}

#[test]
fn secret_looking_values_stay_encoded() {
    use base64::Engine as _;
    // the value is kept base64-encoded and decoded at use, as AGENTS.md demands
    let encoded = "cGxhaW4ta2V5LW9uZQ==";
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .unwrap();
    let text = format!(
        "version: 2\nconnections:\n  c: {{type: s3, region: r}}\nflags:\n  sources:\n    - {{connection: c, key: f.yaml}}\n  apiKeys: [{}]\n",
        String::from_utf8(decoded).unwrap()
    );
    assert_eq!(
        semaffore_testhelpers::bootstrap(&text)
            .unwrap()
            .flags
            .unwrap()
            .api_keys
            .len(),
        1
    );
}

#[test]
fn valkey_atomic_unset_stays_unset_for_the_store_default() {
    let table = [
        ("", None),
        (", atomic: true", Some(true)),
        (", atomic: false", Some(false)),
    ];
    for (extra, want) in table {
        let yaml = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"h:1\"]{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
        );
        let boot = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let Some(Connection::Valkey(conn)) = boot.connections.get("v") else {
            panic!("not valkey");
        };
        assert_eq!(conn.atomic, want, "{extra}");
    }
}
