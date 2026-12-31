//! `StoreError::class`.

use rstest::rstest;
use semaffore_core::{Class, StoreError};

#[rstest]
#[case::timeout(StoreError::Timeout, Class::Timeout)]
#[case::the_class_of_the_dial(StoreError::Unreached(Class::Timeout), Class::Timeout)]
#[case::unavailable(StoreError::Unavailable, Class::Other)]
#[case::read_only(StoreError::ReadOnly, Class::Other)]
#[case::wrong_type(StoreError::WrongType, Class::Other)]
fn class(#[case] error: StoreError, #[case] want: Class) {
    assert_eq!(error.class(), want);
}
