//! Rows of the usage key layout against the literal keys of semaphore `internal/usagekit/layout/layout_test.go`
//! (the table with `semaphore:usage:v1:{tenant}:h:2026-12-09T09`, and the prefix, escape and brace rows).

#![cfg(test)]

use jiff::Timestamp;
use semaffore_valkey::usage::{InvalidPrefix, Layout};

fn at() -> Timestamp {
    "2026-12-09T09:05:00Z".parse().unwrap()
}

/// The rows of Go `layout_test.go`: the keys are `<prefix>:v1:{<tag>}:h:2026-12-09T09`, `...:d:2026-12-09`, `...:last`.
#[test]
fn keys_equal_the_literals_of_the_go_layout_tests() {
    for (name, prefix, set, base, tag) in [
        ("plain", "", "tenant", "semaphore:usage", "tenant"),
        ("prefix", "x:y", "t", "x:y", "t"),
        ("open brace", "", "a{b", "semaphore:usage", "a%7Bb"),
        ("close brace", "", "a}b", "semaphore:usage", "a%7Db"),
        ("colon", "", "a:b", "semaphore:usage", "a:b"),
        ("percent", "", "a%b", "semaphore:usage", "a%25b"),
        (
            "escape of an escape",
            "",
            "a%7Bb",
            "semaphore:usage",
            "a%257Bb",
        ),
        ("empty name", "", "", "semaphore:usage", "%"),
    ] {
        let layout = Layout::new(prefix).unwrap();
        assert_eq!(
            layout.hour_key(set, at()),
            format!("{base}:v1:{{{tag}}}:h:2026-12-09T09"),
            "{name}"
        );
        assert_eq!(
            layout.day_key(set, at()),
            format!("{base}:v1:{{{tag}}}:d:2026-12-09"),
            "{name}"
        );
        assert_eq!(
            layout.last_key(set),
            format!("{base}:v1:{{{tag}}}:last"),
            "{name}"
        );
    }
}

#[test]
fn marker_retention_and_brace_prefix() {
    let layout = Layout::new("").unwrap();
    assert_eq!(
        layout.marker_key("tenant", "abc-1"),
        "semaphore:usage:v1:{tenant}:m:abc-1"
    );
    assert_eq!(layout.retention_key(), "semaphore:usage:v1:retention");
    assert_eq!(Layout::new("a{b").unwrap_err(), InvalidPrefix);
}
