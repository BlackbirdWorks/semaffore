//! The marker written where a bootstrap file holds a secret, in the right shape or a wrong one.

use semaffore_config::schema::{BOOTSTRAP, Node, Step};
use semaffore_config::{Bootstrap, Overrides};
use yaml_serde::{Mapping, Value};

use crate::marker::{MARKER, Marked, document};

/// Write the marker into `text`, a bootstrap file, and read it: nothing the relay tells about it holds the marker.
///
/// What the `bootstrap_yaml` target checks of an input, and the test of its regressions of each row, named by `case`.
///
/// # Panics
/// When the marker is told.
pub(crate) fn check_markers(case: &str, text: &str) {
    if let Some(marked) = nested_key(text) {
        let checked = Bootstrap::check_rules(&marked.text, &Overrides::default());
        for lines in [&checked.faults, &checked.rules, &checked.lost] {
            check_told(case, &marked, &lines.join(" "));
        }
        if let Err(error) = Bootstrap::from_yaml_with(&marked.text, &Overrides::default()) {
            check_told(case, &marked, &format!("{error} {error:?}"));
        }
    }
    for marked in [Marked::of(text), secret_setting(text)]
        .into_iter()
        .flatten()
    {
        let read = Bootstrap::from_yaml_with(&marked.text, &Overrides::default());
        marked.check(case, &read);
        let checked = Bootstrap::check_rules(&marked.text, &Overrides::default());
        check_told(case, &marked, &checked.faults.join(" "));
        // the reader writes no log; the relay logs the error and the names of the ignored keys
        if let Ok(read) = &read {
            let ignored: Vec<String> = read.ignored.iter().map(ToString::to_string).collect();
            check_told(case, &marked, &ignored.join(" "));
        }
    }
}

/// `text`, a bootstrap file, with the marker written where one of its secret-bearing settings stands.
///
/// The marker stands in its place, in a wrong shape, as a map key, or as the user information of an address. `None`
/// without such a setting.
#[must_use]
pub(crate) fn secret_setting(text: &str) -> Option<Marked> {
    let mut document = document(text)?;
    let count = settings(&mut document, "", &mut |_| {});
    let sum: usize = text.bytes().map(usize::from).sum();
    let wanted = sum.checked_rem(count)?;
    let form = sum.checked_div(count)?;
    let mut at = 0;
    settings(&mut document, "", &mut |setting| {
        if at == wanted {
            setting.write(form);
        }
        at = at.saturating_add(1);
    });
    let text = yaml_serde::to_string(&document).ok()?;
    Some(Marked { text, secret: true })
}

/// `text`, a bootstrap file, with the marker written as a key below one of its settings that takes no mapping of
/// settings, at some depth. No line about the file may name it. `None` without such a setting.
#[must_use]
pub(crate) fn nested_key(text: &str) -> Option<Marked> {
    let mut document = document(text)?;
    let count = values(&mut document, BOOTSTRAP, &mut |_| {});
    let sum: usize = text.bytes().map(usize::from).sum();
    let wanted = sum.checked_rem(count)?;
    let form = sum.checked_div(count)?;
    let mut at = 0;
    values(&mut document, BOOTSTRAP, &mut |value| {
        if at == wanted {
            // every other round, the key is spelled like a list index
            let name = if form / 4 % 2 == 0 {
                MARKER.to_owned()
            } else {
                format!("[{MARKER}]")
            };
            let keyed = |inner: Value| {
                Value::Mapping(Mapping::from_iter([(Value::String(name.clone()), inner)]))
            };
            *value = match form % 4 {
                0 => keyed(Value::Null),
                1 => keyed(keyed(Value::Null)),
                2 => Value::Sequence(vec![keyed(Value::Null)]),
                _ => Value::Mapping(Mapping::from_iter([(
                    Value::String("a".to_owned()),
                    keyed(Value::Null),
                )])),
            };
        }
        at = at.saturating_add(1);
    });
    let text = yaml_serde::to_string(&document).ok()?;
    Some(Marked { text, secret: true })
}

/// Visit every value of the document that the schema says takes no mapping of settings; how many there are.
fn values(value: &mut Value, node: &'static Node, visit: &mut impl FnMut(&mut Value)) -> usize {
    if matches!(node, Node::Value) {
        visit(value);
        return 1;
    }
    match value {
        Value::Mapping(map) => map
            .iter_mut()
            .filter(|(key, _)| key.as_str() != Some("<<"))
            .filter_map(|(key, item)| {
                let name = key.as_str()?;
                Some((name, node.below(Step::Key(name))?, item))
            })
            .map(|(name, below, item)| match name {
                // by its node too: `client` is also a name an owner gives a connection
                "client" if matches!(below, Node::Value) => client_values(item, visit),
                _ => values(item, below, visit),
            })
            .sum(),
        Value::Sequence(items) => node.below(Step::Item).map_or(0, |below| {
            items
                .iter_mut()
                .map(|item| values(item, below, visit))
                .sum()
        }),
        _ => 0,
    }
}

/// The blocks of settings within a `client` block: a key written into one of them is told.
const CLIENT_BLOCKS: [&str; 4] = ["Dialer", "Resolver", "KeepAliveConfig", "ClusterOption"];

/// Visit every setting of a `client` block that is no block of settings itself. The schema has the block as free data,
/// but its keys are settings of the client library and an unknown one is told by name, as semaphore tells it, so the
/// marker goes below a setting and never into the block or a block within it.
fn client_values(block: &mut Value, visit: &mut impl FnMut(&mut Value)) -> usize {
    let Value::Mapping(map) = block else {
        return 0;
    };
    map.iter_mut()
        .filter(|(key, _)| key.as_str() != Some("<<"))
        .map(|(key, item)| {
            if item.is_mapping() {
                client_values(item, visit)
            } else if CLIENT_BLOCKS.iter().any(|name| {
                key.as_str()
                    .is_some_and(|key| name.eq_ignore_ascii_case(key))
            }) {
                0
            } else {
                visit(item);
                1
            }
        })
        .sum()
}

/// A text the relay logs about an accepted document holds no secret.
///
/// # Panics
/// When it does.
fn check_told(case: &str, marked: &Marked, told: &str) {
    assert!(
        !marked.secret || !told.contains(MARKER),
        "{case}: a secret of the document is told: {told}"
    );
}

/// A place of a bootstrap file where a secret can be written.
enum Setting<'a> {
    /// A secret or a list of secrets.
    Secret(&'a mut Value),
    /// An address, which can carry user information.
    Address(&'a mut Value),
    /// `auth`, where a mis-indented admin key is a key.
    Auth(&'a mut Mapping),
    /// A `client` block, free-form.
    Client(&'a mut Mapping),
}

impl Setting<'_> {
    fn write(self, form: usize) {
        let marker = || Value::String(MARKER.to_owned());
        let keyed = |value: Value| Value::Mapping(Mapping::from_iter([(marker(), value)]));
        match self {
            Self::Secret(value) => {
                *value = match form % 6 {
                    0 => marker(),
                    1 => Value::Sequence(vec![marker()]),
                    2 => keyed(Value::Null),
                    3 => keyed(marker()),
                    4 => Value::Sequence(vec![keyed(Value::Null)]),
                    _ => Value::String(format!("x, expected {MARKER}")),
                };
            }
            Self::Address(value) => {
                let text = match form % 3 {
                    0 => format!("http://u:{MARKER}@h:1"),
                    1 => format!("https://{MARKER}@h"),
                    _ => format!("u:{MARKER}@h:1"),
                };
                let text = Value::String(text);
                *value = if value.is_sequence() {
                    Value::Sequence(vec![text])
                } else {
                    text
                };
            }
            Self::Auth(map) => {
                map.insert(marker(), marker());
            }
            Self::Client(map) => {
                map.insert(Value::String("Password".to_owned()), marker());
            }
        }
    }
}

/// Visit every secret-bearing setting, in the order of the document; how many there are. User data is left alone.
fn settings(value: &mut Value, parent: &str, visit: &mut impl FnMut(Setting<'_>)) -> usize {
    match value {
        Value::Sequence(items) => items
            .iter_mut()
            .map(|item| settings(item, parent, visit))
            .sum(),
        Value::Mapping(map) => map
            .iter_mut()
            .map(|(key, item)| match key.as_str().unwrap_or_default() {
                "contextEnrichment" | "meta" => 0,
                "apiKeys" | "adminKeys" | "password" | "accessKeyId" | "secretAccessKey"
                | "sessionToken" | "externalId" => {
                    visit(Setting::Secret(item));
                    1
                }
                "key" if parent == "tls" => {
                    visit(Setting::Secret(item));
                    1
                }
                "endpoint" | "stsEndpoint" | "otlpEndpoint" | "addresses" => {
                    visit(Setting::Address(item));
                    1
                }
                name @ ("auth" | "client") => {
                    let Value::Mapping(inner) = item else {
                        return 0;
                    };
                    visit(if name == "auth" {
                        Setting::Auth(inner)
                    } else {
                        Setting::Client(inner)
                    });
                    settings(item, name, visit).saturating_add(1)
                }
                name => settings(item, name, visit),
            })
            .sum(),
        Value::Tagged(tagged) => settings(&mut tagged.value, parent, visit),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => 0,
    }
}
