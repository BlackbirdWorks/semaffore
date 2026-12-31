//! `SdkMeta::token`: what tells one version of the metadata from another.

use rstest::rstest;
use semaffore_core::{SdkMeta, WriterHints};

#[rstest]
#[case::no_version(None, None, None)]
#[case::a_version(Some(3), None, Some("m:3"))]
#[case::a_version_and_its_time(Some(3), Some("t1"), Some("m:3:t1"))]
#[case::a_time_alone(None, Some("t1"), None)]
fn token(#[case] version: Option<i64>, #[case] at: Option<&str>, #[case] want: Option<&str>) {
    let meta = SdkMeta {
        version,
        updated_at: at.map(str::to_owned),
        members: None,
        pending: false,
        writer: WriterHints::default(),
    };
    assert_eq!(meta.token().as_deref(), want);
}
