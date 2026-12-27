//! The bounds of the values that a `Scrubber` holds, and the matches that overlap.
#![cfg(test)]

use semaffore_core::Scrubber;

#[test]
fn a_set_past_its_bound_drops_the_oldest_value_and_no_value_of_another_set() {
    let scrubber = Scrubber::default();
    scrubber.add("configured-word");
    scrubber.add_renewed("renewed-word");
    let words: Vec<String> = (0..=10_000).map(|i| format!("word-{i:05}-")).collect();
    scrubber.add_api_keys(words.iter().map(String::as_str));
    // held again: nothing is new, and it is no longer the oldest
    scrubber.add_api_keys(std::iter::once("word-00001-"));
    scrubber.add_api_keys(std::iter::once("word-after-"));
    scrubber.add("word-that-overlaps");
    scrubber.add("overlaps-another");
    let rows = [
        ("word-00000-", "word-00000-"),
        ("word-00001-", "[redacted]"),
        ("word-00002-", "word-00002-"),
        ("word-10000-", "[redacted]"),
        ("word-after-", "[redacted]"),
        ("configured-word", "[redacted]"),
        ("renewed-word", "[redacted]"),
        ("word-that-overlaps-another", "[redacted]"),
    ];
    let got = rows.map(|(said, _)| (said, scrubber.scrub(said).into_owned()));
    assert_eq!(got, rows.map(|(said, want)| (said, want.to_owned())));
}
