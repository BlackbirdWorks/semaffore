//! The replay of the recorded Go corpora.

use serde_json::Value;

/// Whether two JSON values are equal, a number by its value and not by how it was written.
///
/// ```
/// use serde_json::json;
///
/// assert!(semaffore_testhelpers::same_json(&json!(1), &json!(1.0)));
/// assert!(!semaffore_testhelpers::same_json(&json!(1), &json!("1")));
/// ```
#[must_use]
pub fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            if let (Some(i), Some(j)) = (x.as_i64(), y.as_i64()) {
                i == j
            } else if let (Some(i), Some(j)) = (x.as_u64(), y.as_u64()) {
                i == j
            } else {
                x.as_f64() == y.as_f64()
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_json(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| same_json(v, w)))
        }
        _ => a == b,
    }
}

/// How many rows to read, or `None` for all of them.
///
/// Miri runs every row about a thousand times slower, and a replay of
/// the whole corpus finds no undefined behaviour that a spread sample does not, so under Miri a sample is the default
/// (`SEMAFFORE_SAMPLE` changes the bound, zero reads everything); every other run reads all rows.
///
/// ```
/// assert_ne!(semaffore_testhelpers::corpus_sample(), Some(0));
/// ```
#[must_use]
pub fn corpus_sample() -> Option<usize> {
    // the edge of the test harness, which has no `main` to hand the value in
    corpus_sample_from(|name| std::env::var(name).ok())
}

/// [`corpus_sample`] with `var` giving the value of an environment variable.
///
/// ```
/// use semaffore_testhelpers::corpus_sample_from;
///
/// assert_eq!(corpus_sample_from(|_| Some("5".to_owned())), Some(5));
/// assert_eq!(corpus_sample_from(|_| Some("0".to_owned())), None);
/// ```
#[must_use]
pub fn corpus_sample_from(var: impl FnOnce(&str) -> Option<String>) -> Option<usize> {
    let set = var("SEMAFFORE_SAMPLE").and_then(|rows| rows.parse().ok());
    set.or_else(|| cfg!(miri).then_some(300))
        .filter(|rows| *rows > 0)
}
