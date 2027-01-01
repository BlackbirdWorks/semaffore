//! `FileSource::from_connection`: the source of a `file` connection and its request limit.

use std::sync::Arc;

use rstest::rstest;
use semaffore_config::FileConnection;
use semaffore_core::Monotonic;
use semaffore_file::{FileBuildError, FileSource};

#[rstest]
#[case::a_path("{path: .}", Ok(false))]
#[case::a_limit("{path: ., maxRequestsPerSecond: 5}", Ok(true))]
#[case::a_limit_of_zero_is_none("{path: ., maxRequestsPerSecond: 0}", Ok(false))]
#[case::no_path("{}", Err(FileBuildError::NoPath("one".to_owned())))]
fn from_connection(#[case] yaml: &str, #[case] want: Result<bool, FileBuildError>) {
    let connection: FileConnection = semaffore_config::yaml::from_str(yaml).unwrap();
    let got = FileSource::from_connection("one", &connection, Arc::new(Monotonic::start()))
        .map(|(_, limit)| limit.is_some());
    assert_eq!(got, want);
}
