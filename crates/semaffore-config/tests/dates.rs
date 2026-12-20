//! Dates, read as the relay of semaphore reads them. Each row is a text and what semaphore's own code answered for it
//! (Go `flagspec.ParseUTC` for a quoted text, the YAML library of that code for an unquoted one, and
//! `time.Parse(time.RFC3339, ..)` for the `currentDateTime` of a request): the instant as `seconds.nanoseconds`
//! since the epoch, or `None` when the text is refused.

use semaffore_config::{UtcTime, parse_current_date_time};

fn show(nanos: i128) -> String {
    format!(
        "{}.{:09}",
        nanos.div_euclid(1_000_000_000),
        nanos.rem_euclid(1_000_000_000)
    )
}

/// text, quoted (and JSON, TOML string), unquoted YAML, `currentDateTime`.
type Row = (
    &'static str,
    Option<&'static str>,
    Option<&'static str>,
    Option<&'static str>,
);

const ROWS: &[Row] = &[
    (
        "2026-01-01",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        None,
    ),
    ("2026-1-1", None, Some("1767225600.000000000"), None),
    ("2026-01-1", None, Some("1767225600.000000000"), None),
    ("2026-1-01", None, Some("1767225600.000000000"), None),
    ("2026-02-30", None, None, None),
    (
        "2024-02-29",
        Some("1709164800.000000000"),
        Some("1709164800.000000000"),
        None,
    ),
    ("2025-02-29", None, None, None),
    (
        "2026-01-01T00:00:00Z",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
    ),
    (
        "2026-01-01T00:00:00.5Z",
        Some("1767225600.500000000"),
        Some("1767225600.500000000"),
        Some("1767225600.500000000"),
    ),
    (
        "2026-01-01T00:00:00,5Z",
        Some("1767225600.500000000"),
        Some("1767225600.500000000"),
        Some("1767225600.500000000"),
    ),
    ("2026-01-01T00:00:00.Z", None, None, None),
    (
        "2026-01-01T00:00:00.123456789Z",
        Some("1767225600.123456789"),
        Some("1767225600.123456789"),
        Some("1767225600.123456789"),
    ),
    (
        "2026-01-01T00:00:00.1234567890123Z",
        Some("1767225600.123456789"),
        Some("1767225600.123456789"),
        Some("1767225600.123456789"),
    ),
    (
        "2026-01-01T00:00:00+02:00",
        Some("1767218400.000000000"),
        Some("1767218400.000000000"),
        Some("1767218400.000000000"),
    ),
    (
        "2026-01-01T00:00:00-05:30",
        Some("1767245400.000000000"),
        Some("1767245400.000000000"),
        Some("1767245400.000000000"),
    ),
    ("2026-01-01T00:00:00+02", None, None, None),
    ("2026-01-01T00:00:00+0200", None, None, None),
    (
        "2026-01-01T00:00:00+24:00",
        Some("1767139200.000000000"),
        Some("1767139200.000000000"),
        Some("1767139200.000000000"),
    ),
    (
        "2026-01-01T00:00:00+24:60",
        Some("1767135600.000000000"),
        Some("1767135600.000000000"),
        Some("1767135600.000000000"),
    ),
    ("2026-01-01T00:00:00+24:61", None, None, None),
    ("2026-01-01T00:00:00+25:00", None, None, None),
    ("2026-01-01T00:00:00Z[Europe/Paris]", None, None, None),
    ("2026-01-01T00:00:00+02:00[UTC]", None, None, None),
    ("2026-01-01T10", None, None, None),
    ("2026-01-01T10:00", None, None, None),
    (
        "2026-01-01T3:04:05Z",
        Some("1767236645.000000000"),
        Some("1767236645.000000000"),
        Some("1767236645.000000000"),
    ),
    (
        "2026-01-01T03:4:05Z",
        None,
        Some("1767236645.000000000"),
        None,
    ),
    (
        "2026-01-01T03:04:5Z",
        None,
        Some("1767236645.000000000"),
        None,
    ),
    ("2026-01-01T24:00:00Z", None, None, None),
    (
        "2026-01-01T23:59:59Z",
        Some("1767311999.000000000"),
        Some("1767311999.000000000"),
        Some("1767311999.000000000"),
    ),
    ("2026-12-31T23:59:60Z", None, None, None),
    ("2026-12-31T23:59:60", None, None, None),
    (
        "2026-01-01T00:00:00",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        None,
    ),
    (
        "2026-01-01 00:00:00",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        None,
    ),
    (
        "2026-01-01  00:00:00",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        None,
    ),
    ("2026-01-01 00:00:00+01:00", None, None, None),
    ("2026-01-01 00:00:00Z", None, None, None),
    ("2026-01-01t00:00:00z", None, None, None),
    (
        "2026-01-01t00:00:00Z",
        None,
        Some("1767225600.000000000"),
        None,
    ),
    ("2026-01-01T00:00:00z", None, None, None),
    ("2026-1-1T0:0:0Z", None, Some("1767225600.000000000"), None),
    ("2026-1-1t0:0:0Z", None, Some("1767225600.000000000"), None),
    ("2026-1-1 0:0:0", None, Some("1767225600.000000000"), None),
    ("2026-1-1 0:0:0.5", None, Some("1767225600.500000000"), None),
    (
        "0000-01-01T00:00:00Z",
        Some("-62167219200.000000000"),
        Some("-62167219200.000000000"),
        Some("-62167219200.000000000"),
    ),
    (
        "0000-01-01T00:00:00+01:00",
        None,
        None,
        Some("-62167222800.000000000"),
    ),
    (
        "0001-01-01T00:00:00Z",
        Some("-62135596800.000000000"),
        Some("-62135596800.000000000"),
        Some("-62135596800.000000000"),
    ),
    (
        "9999-12-31T12:00:00Z",
        Some("253402257600.000000000"),
        Some("253402257600.000000000"),
        Some("253402257600.000000000"),
    ),
    (
        "9999-12-31T23:59:59Z",
        Some("253402300799.000000000"),
        Some("253402300799.000000000"),
        Some("253402300799.000000000"),
    ),
    (
        "9999-12-31T23:59:59.999999999Z",
        Some("253402300799.999999999"),
        Some("253402300799.999999999"),
        Some("253402300799.999999999"),
    ),
    (
        "9999-12-31T23:00:00-02:00",
        None,
        None,
        Some("253402304400.000000000"),
    ),
    (
        "9999-12-31T23:59:59-00:30",
        None,
        None,
        Some("253402302599.000000000"),
    ),
    (
        "9999-12-31",
        Some("253402214400.000000000"),
        Some("253402214400.000000000"),
        None,
    ),
    ("10000-01-01T00:00:00Z", None, None, None),
    (
        "1970-01-01T00:00:00Z",
        Some("0.000000000"),
        Some("0.000000000"),
        Some("0.000000000"),
    ),
    (
        "1969-12-31T23:59:59.5Z",
        Some("-1.500000000"),
        Some("-1.500000000"),
        Some("-1.500000000"),
    ),
    (
        "1900-01-01",
        Some("-2208988800.000000000"),
        Some("-2208988800.000000000"),
        None,
    ),
    (
        "2262-04-12T00:00:00Z",
        Some("9223372800.000000000"),
        Some("9223372800.000000000"),
        Some("9223372800.000000000"),
    ),
    ("2026-13-01", None, None, None),
    ("2026-00-01", None, None, None),
    ("2026-01-00", None, None, None),
    ("yesterday", None, None, None),
    ("1767323045", None, None, None),
    ("20260101", None, None, None),
    ("2026/01/01", None, None, None),
    (
        "2026-01-01T00:00:00+00:00",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
    ),
    (
        "2026-01-01T00:00:00-00:00",
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
        Some("1767225600.000000000"),
    ),
    ("2026-01-01T00:00:00Z extra", None, None, None),
    ("+2026-01-01", None, None, None),
];

#[test]
fn utc_time_reads_what_semaphore_reads() {
    for (text, quoted, plain, _) in ROWS {
        // semaffore sees the text, not its quoting: it takes the forms of either reader. A form that only the YAML
        // library of semaphore reads (`2026-1-1`) is read here as well, so that an unquoted date is never refused.
        let want = quoted.or(*plain);
        let got = text.parse::<UtcTime>().ok().map(|t| show(t.unix_nanos()));
        assert_eq!(got.as_deref(), want, "{text:?}");
    }
}

#[test]
fn current_date_time_reads_rfc3339_only() {
    for (text, _, _, current) in ROWS {
        let got = parse_current_date_time(text).map(show);
        assert_eq!(got.as_deref(), *current, "{text:?}");
    }
}
