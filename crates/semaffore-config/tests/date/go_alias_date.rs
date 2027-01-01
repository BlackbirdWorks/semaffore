//! Aliases and dates as the Go readers take them. The expected results are recorded from semaphore's
//! `flagsource.DecodeSetFile` and `bootstrap.Parse` (`tools/golden/aliases`).

use semaffore_config::ConfigError;
use serde::Deserialize;

const ROWS: &str = include_str!("../fixtures/golden/aliases.jsonl");

#[derive(Deserialize)]
struct Row {
    name: String,
    reader: Reader,
    input: String,
    /// A refused document starts with `refused`; for a set file the message follows.
    want: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Reader {
    /// The API keys of a flag set file, joined by a space. No list or an empty list reads as no keys.
    ApiKeys,
    /// The keys of the enrichment and the text of each value.
    Enrichment,
    /// A bootstrap document whose keys are only picked out by the first look.
    Bootstrap,
}

fn read(reader: &Reader, input: &str) -> String {
    match reader {
        Reader::ApiKeys => match semaffore_config::SetFile::from_yaml(input) {
            Ok(file) => {
                let keys: Vec<&str> = file
                    .api_keys
                    .iter()
                    .map(semaffore_config::ApiKey::expose)
                    .collect();
                keys.join(" ")
            }
            Err(error) => format!("refused: {error}"),
        },
        Reader::Enrichment => match semaffore_testhelpers::bootstrap(input) {
            Ok(file) => {
                let entries: Vec<String> = file
                    .evaluation
                    .context_enrichment
                    .iter()
                    .map(|(key, value)| format!("{key}={}", value.as_str().unwrap_or("?")))
                    .collect();
                entries.join(" ")
            }
            Err(error) => refused(&error),
        },
        Reader::Bootstrap => semaffore_testhelpers::bootstrap(input)
            .map_or_else(|error| refused(&error), |_| "read".to_owned()),
    }
}

/// A bootstrap document is refused by the reader of the text.
fn refused(error: &ConfigError) -> String {
    match error {
        ConfigError::Yaml(_) => "refused".to_owned(),
        other => format!("refused by another error: {other}"),
    }
}

#[test]
fn documents_are_read_as_semaphore_reads_them() -> Result<(), serde_json::Error> {
    let rows: Vec<Row> = ROWS
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let got: Vec<(&str, String)> = rows
        .iter()
        .map(|row| (row.name.as_str(), read(&row.reader, &row.input)))
        .collect();
    let want: Vec<(&str, &str)> = rows
        .iter()
        .map(|row| (row.name.as_str(), row.want.as_str()))
        .collect();
    assert_eq!(rows.len(), 24);
    let got: Vec<(&str, &str)> = got
        .iter()
        .map(|(name, read)| (*name, read.as_str()))
        .collect();
    assert_eq!(got, want);
    Ok(())
}
