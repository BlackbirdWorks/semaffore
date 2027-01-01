//! The percentage shares of a rule, held without the spare room of a map.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize, Serializer};

/// Shares by variation name, in the order of the names, as one slice of the size of its entries.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
///
/// use semaffore_config::Percentages;
///
/// let shares = Percentages::from(BTreeMap::from([("on".to_owned(), 90.0), ("off".to_owned(), 10.0)]));
/// assert_eq!(shares.iter().collect::<Vec<_>>(), [("off", 10.0), ("on", 90.0)]);
/// assert!(!shares.is_empty());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(from = "BTreeMap<String, f64>")]
pub struct Percentages(Box<[(Box<str>, f64)]>);

impl Percentages {
    /// Names and shares, in the order of the names.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, f64)> + DoubleEndedIterator + Clone {
        self.0.iter().map(|(name, share)| (name.as_ref(), *share))
    }

    /// Whether no variation has a share.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<BTreeMap<String, f64>> for Percentages {
    fn from(map: BTreeMap<String, f64>) -> Self {
        Self(
            map.into_iter()
                .map(|(name, share)| (name.into_boxed_str(), share))
                .collect(),
        )
    }
}

impl Serialize for Percentages {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}
