use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::{Percentages, gojson};

#[rstest]
#[case::none(&[], true, "{}")]
#[case::in_the_order_of_the_names(&[("on", 90.0), ("off", 10.0)], false, r#"{"off":10,"on":90}"#)]
fn from_map(
    #[case] shares: &[(&str, f64)],
    #[case] empty: bool,
    #[case] json: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let map: BTreeMap<String, f64> = shares
        .iter()
        .map(|(name, share)| ((*name).to_owned(), *share))
        .collect();
    let want: Vec<(String, f64)> = map.clone().into_iter().collect();
    let percentages = Percentages::from(map);
    let got: Vec<(String, f64)> = percentages
        .iter()
        .map(|(name, share)| (name.to_owned(), share))
        .collect();
    assert_eq!(got, want);
    assert_eq!(percentages.is_empty(), empty);
    assert_eq!(String::from_utf8(gojson::to_vec(&percentages)?)?, json);
    Ok(())
}
