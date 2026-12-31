//! The names in a store (`default_key`, `meta_key`) and the id of an attribute (`segment_id`).

use rstest::rstest;
use semaffore_config::Layout;
use serde_json::{Value, json};

#[rstest]
#[case::a_set("", "vip", Layout::Set, "semaphore:segment:{vip}")]
#[case::keys("", "vip", Layout::Keys, "semaphore:segment:vip:")]
#[case::a_set_under_a_prefix("p:", "vip", Layout::Set, "p:{vip}")]
#[case::keys_under_a_prefix("p:", "vip", Layout::Keys, "p:vip:")]
fn default_key(
    #[case] prefix: &str,
    #[case] name: &str,
    #[case] layout: Layout,
    #[case] want: &str,
) {
    assert_eq!(semaffore_core::default_key(prefix, name, layout), want);
}

#[rstest]
#[case::the_default_prefix("", "semaphore:segment:{vip}:meta")]
#[case::a_prefix("p:", "p:{vip}:meta")]
fn meta_key(#[case] prefix: &str, #[case] want: &str) {
    assert_eq!(semaffore_core::meta_key(prefix, "vip"), want);
}

#[rstest]
#[case::text(json!("alice"), Some("alice"))]
#[case::a_whole_number(json!(42), Some("42"))]
#[case::a_negative_number(json!(-7), Some("-7"))]
#[case::a_boolean(json!(true), None)]
#[case::nothing(Value::Null, None)]
#[case::a_list(json!(["alice"]), None)]
#[case::an_object(json!({"id": "alice"}), None)]
fn segment_id(#[case] value: Value, #[case] want: Option<&str>) {
    assert_eq!(semaffore_core::segment_id(&value).as_deref(), want);
}
