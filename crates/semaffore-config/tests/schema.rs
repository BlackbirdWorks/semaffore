//! The schema table (`semaffore_config::schema`) decides which keys a finding names. Both tests walk the whole table,
//! so a setting added to it is covered at once; a setting missing from it fails the field list test.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use semaffore_config::schema::{BOOTSTRAP, FLAG_FILE, Node, SEGMENTS_FILE, SET_FILE};
use semaffore_config::{Bootstrap, Flags, Overrides, SegmentsDocument, SetFile};

const MARK: &str = "Zq9mArKeR";
const UNKNOWN: &str = "zzUnknown";

#[derive(Clone, Copy)]
enum Step {
    Key(&'static str),
    Name,
    Item,
}

struct Place {
    steps: Vec<Step>,
    /// The `type` or `kind` of each mapping on the way that says one.
    kinds: Vec<(usize, &'static str, &'static str)>,
    node: &'static Node,
}

impl Place {
    /// The place in one line of YAML, with `value` there.
    fn document(&self, value: &str, root: &Node) -> String {
        let mut text = value.to_owned();
        for (depth, step) in self.steps.iter().enumerate().rev() {
            let here = depth.saturating_add(1);
            if let Some((_, tag, kind)) = self.kinds.iter().find(|(at, ..)| *at == here) {
                let inner = text.strip_prefix('{').and_then(|t| t.strip_suffix('}'));
                if let Some(inner) = inner {
                    text = format!("{{{tag}: {kind}, {inner}}}");
                }
            }
            text = match step {
                Step::Key(name) => format!("{{{name}: {text}}}"),
                Step::Name => format!("{{mine: {text}}}"),
                Step::Item => format!("[{text}]"),
            };
        }
        let is_bootstrap = std::ptr::eq(root, BOOTSTRAP);
        match text.strip_prefix('{') {
            Some(rest) if is_bootstrap && !text.starts_with("{version:") => {
                format!("{{version: 2, {rest}")
            }
            _ => text,
        }
    }
}

fn walk(at: Place, found: &mut Vec<Place>) {
    let below = |step: Step, node: &'static Node, kind: Option<(&'static str, &'static str)>| {
        let mut steps = at.steps.clone();
        steps.push(step);
        let mut kinds = at.kinds.clone();
        kinds.extend(kind.map(|(tag, kind)| (steps.len(), tag, kind)));
        Place { steps, kinds, node }
    };
    match at.node {
        Node::Value => {}
        Node::Map(value) | Node::List(value) => {
            let step = if matches!(at.node, Node::Map(_)) {
                Step::Name
            } else {
                Step::Item
            };
            match value {
                Node::Struct { tag: Some(tag), .. } => {
                    let kinds: &[&str] = if *tag == "type" {
                        &["file", "s3", "valkey"]
                    } else {
                        &["valkey"]
                    };
                    for kind in kinds {
                        walk(below(step, value, Some((tag, kind))), found);
                    }
                }
                _ => walk(below(step, value, None), found),
            }
        }
        Node::Struct { fields, .. } => {
            for (name, node) in *fields {
                if !at.kinds.is_empty() && *name == "type" {
                    continue;
                }
                walk(below(Step::Key(name), node, None), found);
            }
        }
    }
    found.push(at);
}

fn places(root: &'static Node) -> Vec<Place> {
    let mut found = Vec::new();
    walk(
        Place {
            steps: Vec::new(),
            kinds: Vec::new(),
            node: root,
        },
        &mut found,
    );
    found
}

fn told(document: &str, root: &Node) -> String {
    if std::ptr::eq(root, BOOTSTRAP) {
        let checked = Bootstrap::check_rules(document, &Overrides::default());
        let load = Bootstrap::from_yaml_with(document, &Overrides::default()).err();
        format!(
            "{:?}\n{:?}\n{:?}\n{}",
            checked.faults,
            checked.rules,
            checked.lost,
            load.map_or_else(String::new, |error| format!("{error} {error:?}"))
        )
    } else if std::ptr::eq(root, FLAG_FILE) {
        format!("{:?}", Flags::read_faults(document))
    } else if std::ptr::eq(root, SEGMENTS_FILE) {
        format!("{:?}", SegmentsDocument::read_faults(document))
    } else {
        let load = SetFile::from_yaml(document).err();
        format!(
            "{:?}\n{:?}\n{}",
            SetFile::read_faults(document),
            SetFile::sound_entries(document),
            load.map_or_else(String::new, |error| format!("{error} {error:?}"))
        )
    }
}

/// No key written below a setting that takes no mapping of settings is named, however it stands there.
#[test]
fn keys_below_a_value_are_never_told() {
    let shapes = [
        format!("{{{MARK}: 1}}"),
        format!("{{{MARK}: 1, {MARK}: 2}}"),
        format!("{{a: {{{MARK}: null, {MARK}: null}}}}"),
        format!("[{{{MARK}: 1, {MARK}: 2}}]"),
        format!("[[{{{MARK}: {{{MARK}: 1}}}}]]"),
        format!("{{a.b: {{{MARK}: 1, {MARK}: 2}}}}"),
    ];
    let mut walked = 0;
    for root in [BOOTSTRAP, SET_FILE, FLAG_FILE, SEGMENTS_FILE] {
        for place in places(root) {
            // a key directly in a mapping of settings or of names is told; a secret reference and `auth` tell none
            let silent = matches!(place.node, Node::Value | Node::Struct { open: false, .. });
            if !silent {
                continue;
            }
            walked += 1;
            // a key directly in the `client` block of a valkey connection is an option name: an unknown one is told,
            // as semaphore tells it, so only what stands below such a key is looked for
            let options = matches!(place.steps.last(), Some(Step::Key("client")))
                && place.kinds.iter().any(|(_, _, kind)| *kind == "valkey");
            for shape in shapes.iter().skip(if options { 2 } else { 0 }) {
                let document = place.document(shape, root);
                let told = told(&document, root);
                assert!(!told.contains(MARK), "{document}\n{told}");
            }
        }
    }
    assert!(walked > 150, "{walked}");
}

/// The same below a key that no setting has: its own name is told, and nothing under it. So for a connection or an
/// exporter named like a word of the schema.
#[test]
fn keys_below_a_mistyped_setting_and_under_schema_words_are_never_told() {
    let twice = format!("{{{MARK}: 1, {MARK}: 2}}");
    let mut documents = Vec::new();
    for name in [
        "passwd", "Password", "adminKey", "apikeys", "headers", "secret",
    ] {
        documents.push(format!("{{version: 2, {name}: {twice}}}"));
        documents.push(format!(
            "{{version: 2, connections: {{v: {{type: valkey, {name}: {twice}}}}}}}"
        ));
    }
    for name in [
        "connections",
        "exporters",
        "x.exporters",
        "x.connections",
        "a[0]",
    ] {
        for setting in ["password", "endpoint", "addresses", "client"] {
            // the keys directly in a `client` block are option names, which are told
            let below = if setting == "client" {
                format!("{{maxFlushDelay: {twice}}}")
            } else {
                twice.clone()
            };
            documents.push(format!(
                "{{version: 2, connections: {{\"{name}\": {{type: valkey, {setting}: {below}}}}}}}"
            ));
            documents.push(format!(
                "{{version: 2, server: {{collector: {{connections: {{\"{name}\": {{{setting}: {twice}}}}}}}}}}}"
            ));
        }
    }
    for document in documents {
        let told = told(&document, BOOTSTRAP);
        assert!(!told.contains(MARK), "{document}\n{told}");
    }
}

/// A key spelled like a list index, a number or a path is a key all the same: below a value it is not told.
#[test]
fn keys_spelled_like_indices_or_paths_are_never_told() {
    let cases = [
        ("[0]", "[0]"),
        ("[7351]", "7351"),
        ("7352", "7352"),
        ("zz[7353]", "7353"),
        ("zz7354.b", "7354"),
        ("zz7355: b", "7355"),
    ];
    let places = [
        "password: {fromEnv: @}",
        "password: {fromEnv: {a: @}}",
        "password: @",
        "path: @",
        "path: [@]",
    ];
    for (key, told_as) in cases {
        let twice = format!("{{\"{key}\": 1, \"{key}\": 2}}");
        // the element of the list is told as `[0]` itself
        for place in places
            .iter()
            .filter(|it| key != "[0]" || !it.contains("[@]"))
        {
            let place = place.replace('@', &twice);
            let document = format!("{{version: 2, connections: {{v: {{type: valkey, {place}}}}}}}");
            let told = told(&document, BOOTSTRAP);
            assert!(!told.contains(told_as), "{document}\n{told}");
        }
    }
}

fn way(place: &Place) -> String {
    let steps = place.steps.iter().map(|step| match step {
        Step::Key(name) => name,
        Step::Name => "*",
        Step::Item => "[]",
    });
    steps.collect::<Vec<_>>().join(".")
}

/// Each mapping of settings of the table has the fields that the reader of its type lists.
#[test]
fn the_table_has_the_fields_of_the_readers() {
    for root in [BOOTSTRAP, SET_FILE] {
        // by place, what the readers of every type list there, and the fields of the table
        let mut read = BTreeMap::<String, (BTreeSet<String>, BTreeSet<String>)>::new();
        let mut all = BTreeSet::new();
        for place in places(root) {
            let Node::Struct { fields, tag, .. } = place.node else {
                continue;
            };
            // an admin key is a text or a reference: the reader of that choice lists no fields, and its reference is
            // the one of every other secret
            if way(&place) == "auth.adminKeys.[]" {
                continue;
            }
            all.insert(way(&place));
            let document = place.document(&format!("{{{UNKNOWN}: 1}}"), root);
            let told = told(&document, root);
            let listed: BTreeSet<&str> = told
                .lines()
                .next()
                .into_iter()
                .chain(told.lines())
                .filter(|line| {
                    line.contains("unknown field `zzUnknown`") || line.contains("unknown field,")
                })
                .flat_map(|line| line.split("unknown field").skip(1))
                .filter_map(|rest| rest.split_once("expected "))
                .flat_map(|(_, list)| {
                    let list = list.split(" at line ").next().unwrap_or_default();
                    list.split('`').skip(1).step_by(2)
                })
                .collect();
            // the type of this connection does not have the settings on the way: another one reads them
            let under_type = place.kinds.iter().any(|(_, tag, _)| *tag == "type");
            if listed.is_empty() && under_type && place.steps.len() > 2 {
                continue;
            }
            assert!(!listed.is_empty(), "no field list: {document}\n{told}");
            let (listed_there, table) = read.entry(way(&place)).or_default();
            listed_there.extend(listed.iter().map(|name| (*name).to_owned()));
            let fields = fields.iter().map(|(name, _)| (*name).to_owned());
            table.extend(fields.filter(|name| !(*tag == Some("type") && name == "type")));
        }
        assert_eq!(read.keys().cloned().collect::<BTreeSet<_>>(), all);
        for (place, (listed, table)) in read {
            assert_eq!(listed, table, "{place}");
        }
    }
}

/// Aliases that double at each step are not all built again field by field: the reading stops and says so.
#[test]
fn a_reading_of_multiplying_aliases_ends() {
    let mut text = "version: 2\nevaluation:\n  contextEnrichment:\n    a0: &a0 []\n".to_owned();
    for at in 1..31 {
        let below = at - 1;
        let _ = writeln!(text, "    a{at}: &a{at} [*a{below}, *a{below}]");
    }
    let checked = Bootstrap::check_rules(&text, &Overrides::default());
    let cut = "parts of the file hold more values than are read and are not checked";
    assert!(
        checked.faults.iter().any(|fault| fault == cut),
        "{:?}",
        checked.faults
    );
}
