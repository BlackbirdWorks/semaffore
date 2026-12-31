//! The one wording of a name that a user wrote.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Name, Place, Told};

// used by the library of this package
use jiff as _;
use proptest as _;
use semaffore_testhelpers as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;
use yaml_serde as _;

/// What `told` says, as its `Display` and its `Debug`.
fn both(told: Told<'_>) -> (String, String) {
    (told.to_string(), format!("{told:?}"))
}

fn same(want: &str) -> (String, String) {
    (want.to_owned(), want.to_owned())
}

#[rstest]
#[case::a_mark(Place::At(14, 5), "<name on line 14 column 5>")]
#[case::no_mark(Place::Unknown, "<name not shown>")]
#[case::the_first_column(Place::At(1, 1), "<name on line 1 column 1>")]
#[case::a_mark_that_was_not_read(Place::from(None), "<name not shown>")]
fn at(#[case] place: Place, #[case] want: &str) {
    assert_eq!(both(Told::at(place)), same(want));
}

#[rstest]
#[case::a_name("cache")]
#[case::nothing("")]
#[case::it_is_not_looked_at("a b")]
fn accepted(#[case] name: &str) {
    assert_eq!(both(Told::accepted(name)), same(name));
}

#[rstest]
#[case::a_refused_name("a b", "<name on line 3 column 3>")]
#[case::an_accepted_name("cache", "cache")]
#[case::an_upper_case_name("Cache", "<name on line 3 column 3>")]
#[case::no_name_is_no_text_of_a_user("", "")]
fn chosen(#[case] name: &str, #[case] want: &str) {
    assert_eq!(both(Told::chosen(name, Place::At(3, 3))), same(want));
}

#[rstest]
#[case::an_accepted_name(Told::accepted("cache"), "cache")]
#[case::a_place(Told::at(Place::At(1, 2)), "<name on line 1 column 2>")]
#[case::no_mark(Told::at(Place::Unknown), "<name not shown>")]
#[case::a_refused_name(Told::chosen("a b", Place::At(3, 3)), "<name on line 3 column 3>")]
#[case::an_empty_name(Told::accepted(""), "")]
fn of(#[case] told: Told<'_>, #[case] want: &str) {
    assert_eq!(Name::of(told).to_string(), want);
}

#[rstest]
#[case::an_accepted_name(Told::accepted("cache"))]
#[case::a_place(Told::at(Place::At(1, 2)))]
#[case::no_mark(Told::at(Place::Unknown))]
#[case::a_refused_name(Told::chosen("a b", Place::At(3, 3)))]
#[case::an_empty_name(Told::accepted(""))]
fn told(#[case] given: Told<'_>) {
    assert_eq!(Name::of(given).told(), given);
}
