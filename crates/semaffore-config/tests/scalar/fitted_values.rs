//! A flag value and a metadata entry keep all they hold, however deep, and are written as they were read.

use rstest::rstest;
use semaffore_config::{Flags, gojson};

#[rstest]
#[case::an_object_in_an_object(
    "{b: {d: 1, c: [x, {y: null}]}, a: true}",
    r#"{"a":true,"b":{"c":["x",{"y":null}],"d":1}}"#
)]
#[case::a_list_of_lists("[[1, 2, 3], [], [four]]", r#"[[1,2,3],[],["four"]]"#)]
#[case::an_empty_object("{}", "{}")]
#[case::a_text("plain", r#""plain""#)]
fn values_and_metadata(#[case] value: &str, #[case] want: &str) {
    let text = format!(
        "f: {{variations: {{on: {value}}}, metadata: {{note: {value}}}, defaultRule: {{variation: on}}}}"
    );
    let flags = Flags::from_yaml_noting(&text).unwrap().0;
    let flag = &flags.0["f"];

    let written = [
        gojson::to_vec(flag.variations().unwrap()).unwrap(),
        gojson::to_vec(flag.metadata.as_ref().unwrap()).unwrap(),
    ]
    .map(|json| String::from_utf8(json).unwrap());
    assert_eq!(
        written,
        [
            format!(r#"{{"on":{want}}}"#),
            format!(r#"{{"note":{want}}}"#)
        ]
    );
}
