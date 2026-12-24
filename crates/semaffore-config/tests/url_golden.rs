//! Every row of `golden/urls.jsonl`, recorded from semaphore by `tools/golden/urls`: a URL written as
//! `server.ofrepEventStream.baseUrl` and as an entry of `server.streams.allowedOrigins` is taken, or refused with the
//! same text. It pins the part of the URL check that is written here rather than taken from a library.

use std::fmt::Write as _;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::ConfigError;
use serde::Deserialize;

const ROWS: &str = include_str!("golden/urls.jsonl");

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
fn every_url_is_judged_as_semaphore_judges_it() {
    // the first line names the semaphore version
    let rows: Vec<Row> = ROWS
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(rows.len() > 3000, "{} rows", rows.len());
    let mut differences = Vec::new();
    for row in rows {
        let url = row.url.unwrap_or_else(|| {
            String::from_utf8(STANDARD.decode(row.b64.unwrap()).unwrap()).unwrap()
        });
        let value = quoted(&url).unwrap();
        for (path, server, want) in [
            (
                "server.ofrepEventStream.baseUrl",
                format!("ofrepEventStream: {{baseUrl: {value}}}"),
                &row.base_url,
            ),
            (
                "server.streams.allowedOrigins",
                format!("streams: {{allowedOrigins: [{value}]}}"),
                &row.origin,
            ),
        ] {
            let got = reason(path, &server);
            if got.as_ref() != Ok(want) {
                differences.push(format!("{path} of {url:?}: {got:?}, semaphore {want:?}"));
            }
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
}
