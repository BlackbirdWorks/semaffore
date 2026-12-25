//! Every row of `golden/urls.jsonl`, recorded from semaphore by `tools/golden/urls`: a URL written as
//! `server.ofrepEventStream.baseUrl` and as an entry of `server.streams.allowedOrigins` is taken, or refused with the
//! same text, unless `KNOWN_DIFFERENCES` lists it. A listed row that changes side fails, as does an unlisted one.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::ConfigError;
use serde::Deserialize;

const ROWS: &str = include_str!("golden/urls.jsonl");

/// A URL, then what this relay says of it as `baseUrl` and as an origin.
type Listed = (&'static str, &'static str, &'static str);

/// The rows that this relay judges unlike semaphore, by reason. Whether a setting is a URL is the verdict of the `url` library (owner's decision). A URL with an
/// `@` is written as base64, so that no scanner reads it as a credential.
const KNOWN_DIFFERENCES: &[(&str, &[Listed])] = &[
    (
        "any number of slashes after the scheme",
        &[
            ("http:h", "ok", "ok"),
            ("http:/h", "ok", "ok"),
            ("http:///h", "ok", "ok"),
            ("HTTPS:h", "ok", "ok"),
            ("HTTPS:/h", "ok", "ok"),
            ("HTTPS:///h", "ok", "ok"),
        ],
    ),
    (
        "spaces, tabs and line ends are removed",
        &[
            (" http://h", "ok", "ok"),
            ("http://h ", "ok", "ok"),
            ("ht\ttp://h", "ok", "ok"),
            ("http://h\n", "ok", "ok"),
            (" http://localhost:9000", "ok", "ok"),
            ("http://localhost:9000 ", "ok", "ok"),
        ],
    ),
    (
        "a host whose last label is a number is read as IPv4",
        &[
            ("http://minio.1", "bad", "bad"),
            ("http://minio.1:9000", "bad", "bad"),
            ("http://999.1.1.1", "bad", "bad"),
            ("base64:aHR0cDovL0A5OTkuMS4xLjE=", "bad", "bad"),
            ("base64:aHR0cDovL3VAOTk5LjEuMS4x", "bad", "bad"),
            ("base64:aHR0cDovL3U6cEA5OTkuMS4xLjE=", "bad", "bad"),
        ],
    ),
    (
        "no IPv6 zone",
        &[
            ("http://[fe80::1%25eth0]", "bad", "bad"),
            ("http://[fe80::1%25en%200]", "bad", "bad"),
            ("http://[fe80::1%25eth0]:9000", "bad", "bad"),
        ],
    ),
    (
        "host characters and escapes that the library takes",
        &[
            ("http://{host}", "ok", "ok"),
            ("http://${HOST}", "ok", "ok"),
            ("http://h%41", "ok", "ok"),
            ("http://a`b", "ok", "ok"),
            ("http://{host}:9000", "ok", "ok"),
            ("http://${HOST}:9000", "ok", "ok"),
        ],
    ),
    (
        "host characters that the library refuses",
        &[
            ("http://h%25", "bad", "bad"),
            ("http://a<b>", "bad", "bad"),
            ("http://a\u{a0}b", "bad", "bad"),
        ],
    ),
    (
        "a backslash that the library reads as a slash is refused wherever it stands",
        &[("http://h/\\", "bad", "bad")],
    ),
    (
        "an empty user part is none",
        &[("base64:aHR0cDovL0Bo", "ok", "ok")],
    ),
    (
        "a user part that Go cannot read",
        &[
            ("base64:aHR0cDovL8OpQGg=", "cred", "bad"),
            ("base64:aHR0cDovL3UgdkBo", "cred", "bad"),
        ],
    ),
    (
        "no host before the port",
        &[
            ("https://:", "bad", "bad"),
            ("https://:80", "bad", "bad"),
            ("https://:65535", "bad", "bad"),
            ("https://:65536", "bad", "bad"),
        ],
    ),
    (
        "port above 65535",
        &[
            ("https://h:65536", "bad", "bad"),
            ("https://[::1]:65536", "bad", "bad"),
        ],
    ),
    (
        "dot segments are resolved",
        &[("http://h/.", "ok", "ok"), ("http://h/%2e", "ok", "ok")],
    ),
    (
        "escapes after the host are not checked",
        &[
            ("http://h/%", "ok", "path"),
            ("http://h/%zz", "ok", "path"),
            ("http://h#%zz", "query", "path"),
        ],
    ),
];

/// The kind of a verdict.
fn kind(said: &str) -> &'static str {
    let words = [
        ("credentials", "cred"),
        ("trailing slash", "slash"),
        ("no path", "path"),
        ("a query", "query"),
    ];
    match words.into_iter().find(|(words, _)| said.contains(words)) {
        Some((_, kind)) => kind,
        None if said.is_empty() => "ok",
        None => "bad",
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    url: Option<String>,
    b64: Option<String>,
    base_url: String,
    origin: String,
}

/// A double-quoted YAML scalar of any text.
fn quoted(text: &str) -> Result<String, std::fmt::Error> {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            ' '..='~' => out.push(c),
            _ => write!(out, "\\U{:08x}", u32::from(c))?,
        }
    }
    out.push('"');
    Ok(out)
}

/// What is said of the setting at `path`, empty when the file with that server line is taken; `Err` when it is not one
/// refusal of that setting.
fn reason(path: &str, server: &str) -> Result<String, String> {
    let file = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nserver:\n  {server}\n"
    );
    let Err(err) = semaffore_testhelpers::bootstrap(&file) else {
        return Ok(String::new());
    };
    let one = match &err {
        ConfigError::Many(all) => match all.as_slice() {
            [one] => one,
            _ => &err,
        },
        other => other,
    };
    match one {
        ConfigError::Invalid { path: at, reason } if at == path => Ok(reason.clone()),
        other => Err(format!("not one refusal of {path}: {other}")),
    }
}

#[test]
fn every_url_is_judged_as_semaphore_judges_it_but_for_the_known_differences() {
    let mut known = BTreeMap::new();
    for (why, rows) in KNOWN_DIFFERENCES {
        for &(url, base_url, origin) in *rows {
            let url = url.strip_prefix("base64:").map_or_else(
                || url.to_owned(),
                |b64| String::from_utf8(STANDARD.decode(b64).unwrap()).unwrap(),
            );
            let twice = known.insert(url, [base_url, origin]);
            assert!(twice.is_none(), "{why}: a row is listed twice");
        }
    }
    // the first line names the semaphore version
    let rows: Vec<Row> = ROWS
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(rows.len() > 150, "{} rows", rows.len());
    let mut unexpected = Vec::new();
    for row in rows {
        let url = row.url.unwrap_or_else(|| {
            String::from_utf8(STANDARD.decode(row.b64.unwrap()).unwrap()).unwrap()
        });
        let value = quoted(&url).unwrap();
        let ours = [
            reason(
                "server.ofrepEventStream.baseUrl",
                &format!("ofrepEventStream: {{baseUrl: {value}}}"),
            )
            .unwrap(),
            reason(
                "server.streams.allowedOrigins",
                &format!("streams: {{allowedOrigins: [{value}]}}"),
            )
            .unwrap(),
        ];
        let semaphore = [row.base_url, row.origin];
        let as_listed = known.remove(&url).map_or_else(
            || ours == semaphore,
            |listed| {
                let kinds = ours.each_ref().map(|said| kind(said));
                kinds == listed && kinds != semaphore.each_ref().map(|said| kind(said))
            },
        );
        if !as_listed {
            unexpected.push(format!("{url:?}: {ours:?}, semaphore {semaphore:?}"));
        }
    }
    assert!(
        unexpected.is_empty(),
        "{} rows changed side:\n{}",
        unexpected.len(),
        unexpected.join("\n")
    );
    assert!(
        known.is_empty(),
        "listed and not recorded: {:?}",
        known.keys()
    );
}
