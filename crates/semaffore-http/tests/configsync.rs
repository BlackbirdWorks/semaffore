//! `FromRequest` and `Target.Behind` of semaphore (`internal/relay/configsync`): the 13 rows of
//! `TestFromRequestAndBehind` first, then the inputs that a Go program of the same logic (`url.ParseQuery`,
//! `strconv.ParseInt`, `time.Parse(time.RFC3339)`, `Target.Behind`) answered. The served flag set has the tag `abc` and
//! the date 1000 (unix seconds); each row is the query, whether it names a configuration, and whether it is behind.

use std::collections::BTreeMap;
use std::sync::Arc;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::Snapshot;
use semaffore_eval::Queries;
use semaffore_http::Target;
use semaffore_testhelpers::{flag_set, snapshot_of};

/// Each row is a case of its own; `ROWS` lists their names, so that the table cannot shrink unseen.
macro_rules! rows {
    ($($name:ident: ($query:expr, $row_named:expr, $row_behind:expr),)*) => {
        const ROWS: &[&str] = &[$(stringify!($name)),*];

        #[rstest]
        $(#[case::$name($query, $row_named, $row_behind)])*
        fn from_query(
            #[case] query: &str,
            #[case] named: bool,
            #[case] behind: bool,
        ) {
            let served = Timestamp::from_second(1000).unwrap();
            let target = Target::from_query(query);
            assert_eq!(target.is_some(), named);
            assert_eq!(
                target.is_some_and(|t| t.behind("abc", Some(served))),
                behind
            );
        }
    };
}

rows! {
    no_query: ("", false, false),
    a_1_and_b_2: ("a=1&b=2", false, false),
    etag_abc: ("flagConfigEtag=abc", true, false),
    etag_def: ("flagConfigEtag=def", true, true),
    etag_abc_and_date_2000: ("flagConfigEtag=abc&flagConfigLastModified=2000", true, false),
    date_1001: ("flagConfigLastModified=1001", true, true),
    date_1000: ("flagConfigLastModified=1000", true, false),
    date_5: ("flagConfigLastModified=5", true, false),
    date_t002001z: ("flagConfigLastModified=1970-01-01T00:20:01Z", true, true),
    date_t000001z: ("flagConfigLastModified=1970-01-01T00:00:01Z", true, false),
    date_minus_5: ("flagConfigLastModified=-5", false, false),
    date_yesterday: ("flagConfigLastModified=yesterday", false, false),
    etag_empty: ("flagConfigEtag=", false, false),
    etag_pct_ff: ("flagConfigEtag=%ff", true, true),
    etag_pct_e2_pct_82: ("flagConfigEtag=%e2%82", true, true),
    etag_a_space_b: ("flagConfigEtag=a%20b", true, true),
    etag_a_plus_b: ("flagConfigEtag=a+b", true, true),
    etag_pct_zz: ("flagConfigEtag=%zz", false, false),
    etag_pct_4: ("flagConfigEtag=%4", false, false),
    etag: ("flagConfigEtag", false, false),
    etag_abc_and_etag_def: ("flagConfigEtag=abc&flagConfigEtag=def", true, false),
    etag_and_etag_def: ("flagConfigEtag=&flagConfigEtag=def", false, false),
    etag_def_semi_x_1: ("flagConfigEtag=def;x=1", false, false),
    escaped_f_etag_def: ("%66lagConfigEtag=def", true, true),
    escaped_f_etag_abc: ("%66lagConfigEtag=abc", true, false),
    date_t02001z: ("flagConfigLastModified=1970-01-01T0:20:01Z", true, true),
    date_t00001z: ("flagConfigLastModified=1970-01-01T0:00:01Z", true, false),
    etag_def_and_x_1_semi_y: ("flagConfigEtag=def&x=1;y", true, true),
    date_t002060z: ("flagConfigLastModified=1970-01-01T00:20:60Z", false, false),
    date_t002001_lower_z: ("flagConfigLastModified=1970-01-01T00:20:01z", false, false),
    date_lower_t002001z: ("flagConfigLastModified=1970-01-01t00:20:01Z", false, false),
    date_space_002001z: ("flagConfigLastModified=1970-01-01%2000:20:01Z", false, false),
    date_t002001: ("flagConfigLastModified=1970-01-01T00:20:01", false, false),
    date_t002001_plus_01: ("flagConfigLastModified=1970-01-01T00:20:01+01", false, false),
    date_t002001_plus_0100_no_colon: ("flagConfigLastModified=1970-01-01T00:20:01%2B0100", false, false),
    date_t002001_plus_01_colon_00: ("flagConfigLastModified=1970-01-01T00:20:01%2B01:00", true, false),
    date_t012001_plus_0100: ("flagConfigLastModified=1970-01-01T01:20:01%2B01:00", true, true),
    date_t002001_minus_0000: ("flagConfigLastModified=1970-01-01T00:20:01-00:00", true, true),
    date_t002001_plus_2400: ("flagConfigLastModified=1970-01-01T00:20:01%2B24:00", true, false),
    date_t002001_plus_2500: ("flagConfigLastModified=1970-01-01T00:20:01%2B25:00", false, false),
    date_t002001_dot_5z: ("flagConfigLastModified=1970-01-01T00:20:01.5Z", true, true),
    date_t002000_dot_999z: ("flagConfigLastModified=1970-01-01T00:20:00.999Z", true, true),
    date_t001640_dot_000z: ("flagConfigLastModified=1970-01-01T00:16:40.000Z", true, false),
    date_t002001_comma_5z: ("flagConfigLastModified=1970-01-01T00:20:01,5Z", true, true),
    date_t002001_dot_1234567890123z: ("flagConfigLastModified=1970-01-01T00:20:01.1234567890123Z", true, true),
    date_t002001_dot_z: ("flagConfigLastModified=1970-01-01T00:20:01.Z", false, false),
    date_basic_form: ("flagConfigLastModified=19700101T002001Z", false, false),
    date_2999_minus_01_minus_01t000000z: ("flagConfigLastModified=2999-01-01T00:00:00Z", true, true),
    date_0001_minus_01_minus_01t000000z: ("flagConfigLastModified=0001-01-01T00:00:00Z", true, false),
    date_999_minus_01_minus_01t000000z: ("flagConfigLastModified=999-01-01T00:00:00Z", false, false),
    date_1970_minus_02_minus_30t000000z: ("flagConfigLastModified=1970-02-30T00:00:00Z", false, false),
    date_2024_minus_02_minus_29t000000z: ("flagConfigLastModified=2024-02-29T00:00:00Z", true, true),
    date_2023_minus_02_minus_29t000000z: ("flagConfigLastModified=2023-02-29T00:00:00Z", false, false),
    date_1970_minus_13_minus_01t000000z: ("flagConfigLastModified=1970-13-01T00:00:00Z", false, false),
    date_t240000z: ("flagConfigLastModified=1970-01-01T24:00:00Z", false, false),
    date_t006000z: ("flagConfigLastModified=1970-01-01T00:60:00Z", false, false),
    date_t002001zx: ("flagConfigLastModified=1970-01-01T00:20:01Zx", false, false),
    date_space_t002001z: ("flagConfigLastModified=%201970-01-01T00:20:01Z", false, false),
    date_99999999999: ("flagConfigLastModified=99999999999", true, true),
    date_99999999999999999999: ("flagConfigLastModified=99999999999999999999", false, false),
    date_plus_1001: ("flagConfigLastModified=+1001", false, false),
    date_0x3e9: ("flagConfigLastModified=0x3e9", false, false),
    date_1_001: ("flagConfigLastModified=1_001", false, false),
    date_space_1001: ("flagConfigLastModified=%201001", false, false),
    date_1001_space: ("flagConfigLastModified=1001%20", false, false),
    date_1001_dot_5: ("flagConfigLastModified=1001.5", false, false),
    date_empty: ("flagConfigLastModified=", false, false),
    date_t002001_plus_0160: ("flagConfigLastModified=1970-01-01T00:20:01%2B01:60", true, false),
    date_t002001_plus_0161: ("flagConfigLastModified=1970-01-01T00:20:01%2B01:61", false, false),
    lower_e_etag_def: ("flagConfigetag=def", false, false),
    capital_f_etag_def: ("FlagConfigEtag=def", false, false),
    escaped_e_tag_def: ("flagConfig%45tag=def", true, true),
    etag_def_and_date_bad: ("flagConfigEtag=def&flagConfigLastModified=bad", true, true),
    date_1001_and_etag_empty: ("flagConfigLastModified=1001&flagConfigEtag=", true, true),
    date_1001_and_date_5: ("flagConfigLastModified=1001&flagConfigLastModified=5", true, true),
    date_5_and_date_1001: ("flagConfigLastModified=5&flagConfigLastModified=1001", true, false),
    date_1969_minus_12_minus_31t235959z: ("flagConfigLastModified=1969-12-31T23:59:59Z", true, false),
    date_2262_minus_04_minus_12t000000z: ("flagConfigLastModified=2262-04-12T00:00:00Z", true, true),
    date_9999_minus_12_minus_31t235959z: ("flagConfigLastModified=9999-12-31T23:59:59Z", true, true),
}

#[rstest]
fn the_table_keeps_its_rows() {
    assert_eq!(ROWS.len(), 79);
}

/// A flag set with no date and the tag it is served with.
fn served_without_a_date() -> Snapshot {
    let set = flag_set(
        "served".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        String::new(),
        Arc::default(),
    );
    snapshot_of(vec![set])
}

#[rstest]
#[case::the_served_tag_is_named("abc", None, "flagConfigEtag=abc", false)]
#[case::another_tag_is_named("abc", None, "flagConfigEtag=def", true)]
#[case::the_tag_decides_over_the_date(
    "abc",
    Some(1),
    "flagConfigEtag=abc&flagConfigLastModified=2000",
    false
)]
#[case::the_named_date_is_later("abc", Some(1000), "flagConfigLastModified=1001", true)]
#[case::the_named_date_is_the_served_one("abc", Some(1000), "flagConfigLastModified=1000", false)]
#[case::no_date_is_served("abc", None, "flagConfigLastModified=1001", false)]
fn target_behind(
    #[case] tag: &str,
    #[case] date: Option<i64>,
    #[case] query: &str,
    #[case] want: bool,
) {
    let date = date.map(|second| Timestamp::from_second(second).unwrap());
    let target = Target::from_query(query).unwrap();
    assert_eq!(target.behind(tag, date), want);
}

#[rstest]
#[case::no_flag_set_is_not_behind(false, "flagConfigEtag=def", false)]
#[case::another_tag_is_behind(true, "flagConfigEtag=def", true)]
#[case::a_set_with_no_date_is_not_compared(true, "flagConfigLastModified=1001", false)]
fn behind(#[case] with_set: bool, #[case] query: &str, #[case] want: bool) {
    let snapshot = served_without_a_date();
    let set = with_set.then(|| snapshot.sets().next()).flatten();
    assert_eq!(set.is_some(), with_set);
    let target = Target::from_query(query).unwrap();
    let got = semaffore_http::behind(&snapshot, set, &target);
    assert_eq!(got, want);
}

#[rstest]
#[case::at_limit(10_000, true)]
#[case::over_limit(10_001, false)]
fn from_query_parameter_limit(#[case] total: usize, #[case] want: bool) {
    let mut query = String::from("flagConfigEtag=abc");
    for idx in 1..total {
        query.push_str("&k=");
        query.push_str(&idx.to_string());
    }
    assert_eq!(Target::from_query(&query).is_some(), want);
}
