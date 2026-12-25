//! The evaluation context as queries read it.

use serde_json::{Map, Value};

/// What a query reads: the custom attributes, the targeting key and the anonymous flag. The names `key` and
/// `targetingKey` give the targeting key, and `anonymous` the flag, whatever the attributes hold.
#[derive(Debug, Clone, Copy)]
pub struct EvalContext<'a> {
    /// Custom attributes of the request.
    attributes: &'a Map<String, Value>,
    /// The layer over them, shared by every request: a name it holds wins.
    enrichment: Option<&'a Map<String, Value>>,
    /// Targeting key.
    pub key: &'a str,
    /// Anonymous flag.
    pub anonymous: bool,
}

impl<'a> EvalContext<'a> {
    /// A context.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::EvalContext;
    /// use serde_json::Map;
    ///
    /// let attrs = Map::new();
    /// let ctx = EvalContext::new(&attrs, "user-1", false);
    /// assert_eq!(ctx.key, "user-1");
    /// assert!(!ctx.anonymous);
    /// ```
    #[must_use]
    pub const fn new(attributes: &'a Map<String, Value>, key: &'a str, anonymous: bool) -> Self {
        Self {
            attributes,
            enrichment: None,
            key,
            anonymous,
        }
    }

    /// The same context with `enrichment` laid over its attributes: the operator's `contextEnrichment`, read in place.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::EvalContext;
    /// use serde_json::{Map, Value};
    ///
    /// let request = Map::from_iter([("plan".to_owned(), Value::from("free"))]);
    /// let enrichment = Map::from_iter([("plan".to_owned(), Value::from("paid"))]);
    /// let ctx = EvalContext::new(&request, "user-1", false).with_enrichment(&enrichment);
    /// assert_eq!(ctx.attribute("plan"), Some(&Value::from("paid")));
    /// ```
    #[must_use]
    pub const fn with_enrichment(mut self, enrichment: &'a Map<String, Value>) -> Self {
        self.enrichment = Some(enrichment);
        self
    }

    /// The value of the attribute `name`: that of the enrichment when it holds the name, else that of the request.
    #[must_use]
    pub fn attribute(&self, name: &str) -> Option<&'a Value> {
        self.enrichment
            .and_then(|layer| layer.get(name))
            .or_else(|| self.attributes.get(name))
    }
}
