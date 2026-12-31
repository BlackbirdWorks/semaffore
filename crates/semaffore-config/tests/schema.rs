//! The schema table (`semaffore_config::schema`) decides which keys a finding names. Both tests walk the whole table,
//! so a setting added to it is covered at once; a setting missing from it fails the field list test.

use rstest::rstest;
use semaffore_testhelpers::set_file_from_yaml;
use semaffore_testhelpers::sound_entries;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use semaffore_config::schema;
use semaffore_config::schema::{BOOTSTRAP, FLAG_FILE, Node, SEGMENTS_FILE, SET_FILE};
use semaffore_config::{Bootstrap, Flags, Overrides, SegmentsDocument, SetFile};

const WORD_FIELD: &str = "password";

const MARK: &str = "Zq9mArKeR";
const UNKNOWN: &str = "zzUnknown";

// One reading of a document takes many seconds under Miri and this crate has no `unsafe` code of its own: there each
// test walks a spread sample of its documents, and every other run walks all of them.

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
    match at.node {
        Node::Value => {}
        Node::Map(value) | Node::List(value) => walk_entry(&at, value, found),
        Node::Struct { fields, .. } => walk_fields(&at, fields, found),
    }
    found.push(at);
}

/// Walks the node `step` below `at`, under the `type` or `kind` that its mapping says, if it says one.
fn walk_below(
    at: &Place,
    step: Step,
    node: &'static Node,
    kind: Option<(&'static str, &'static str)>,
    found: &mut Vec<Place>,
) {
    let mut steps = at.steps.clone();
    steps.push(step);
    let mut kinds = at.kinds.clone();
    kinds.extend(kind.map(|(tag, kind)| (steps.len(), tag, kind)));
    walk(Place { steps, kinds, node }, found);
}

/// Walks the entry of a map or list, once for each kind that a tagged entry can be.
fn walk_entry(at: &Place, value: &'static Node, found: &mut Vec<Place>) {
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
                walk_below(at, step, value, Some((tag, kind)), found);
            }
        }
        _ => walk_below(at, step, value, None, found),
    }
}

/// Walks the fields of a mapping.
fn walk_fields(
    at: &Place,
    fields: &'static [(&'static str, &'static Node)],
    found: &mut Vec<Place>,
) {
    for (name, node) in fields {
        if !at.kinds.is_empty() && *name == "type" {
            continue;
        }
        walk_below(at, Step::Key(name), node, None, found);
    }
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

fn told_of(document: &str, root: &Node) -> String {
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
        format!("{:?}", Flags::read_each(document).1)
    } else if std::ptr::eq(root, SEGMENTS_FILE) {
        format!("{:?}", SegmentsDocument::read_faults(document))
    } else {
        let load = set_file_from_yaml(document).err();
        format!(
            "{:?}\n{:?}\n{}",
            SetFile::read_faults(document),
            sound_entries(document),
            load.map_or_else(String::new, |error| format!("{error} {error:?}"))
        )
    }
}

/// Each document; under Miri one of them, the one at `turn`, so that the rows take each shape in turn.
fn in_turn(documents: [String; 2], turn: usize) -> Vec<String> {
    let [first, second] = documents;
    match (cfg!(miri), turn % 2) {
        (false, _) => vec![first, second],
        (true, 0) => vec![first],
        (true, _) => vec![second],
    }
}

/// The places below the four roots whose keys are never told.
fn silent_places(root: &'static Node) -> Vec<Place> {
    // a key directly in a mapping of settings or of names is told; a secret reference and `auth` tell none
    places(root)
        .into_iter()
        .filter(|at| matches!(at.node, Node::Value | Node::Struct { open: false, .. }))
        .collect()
}

/// The walk of the schema still finds its places: the rows below prove nothing over a walk that lost them.
#[rstest]
fn the_schema_has_the_places_the_rows_below_walk() {
    let silent: usize = [BOOTSTRAP, SET_FILE, FLAG_FILE, SEGMENTS_FILE]
        .into_iter()
        .map(|root| silent_places(root).len())
        .sum();
    assert!(silent > 150, "{silent}");
}

/// No key written below a setting that takes no mapping of settings is named, however it stands there.
#[rstest]
#[case::bootstrap(BOOTSTRAP)]
#[case::set_file(SET_FILE)]
#[case::flag_file(FLAG_FILE)]
#[case::segments_file(SEGMENTS_FILE)]
fn keys_below_a_value_are_never_told(#[case] root: &'static Node) {
    let shapes = [
        format!("{{{MARK}: 1}}"),
        format!("{{{MARK}: 1, {MARK}: 2}}"),
        format!("{{a: {{{MARK}: null, {MARK}: null}}}}"),
        format!("[{{{MARK}: 1, {MARK}: 2}}]"),
        format!("[[{{{MARK}: {{{MARK}: 1}}}}]]"),
        format!("{{a.b: {{{MARK}: 1, {MARK}: 2}}}}"),
    ];
    let silent = silent_places(root);
    assert!(!silent.is_empty(), "{root:?}");
    let sampled = semaffore_testhelpers::sample(silent, 4);
    for (at, place) in sampled.into_iter().enumerate() {
        // a key directly in the `client` block of a valkey connection is an option name: an unknown one is told,
        // as semaphore tells it, so only what stands below such a key is looked for
        let options = matches!(place.steps.last(), Some(Step::Key("client")))
            && place.kinds.iter().any(|(_, _, kind)| *kind == "valkey");
        let shapes = &shapes[if options { 2 } else { 0 }..];
        // under Miri one shape for each place, each shape in turn
        let shapes: Vec<&String> = if cfg!(miri) {
            shapes.iter().cycle().skip(at).take(1).collect()
        } else {
            shapes.iter().collect()
        };
        for shape in shapes {
            let document = place.document(shape, root);
            let told = told_of(&document, root);
            assert!(!told.contains(MARK), "{document}\n{told}");
        }
    }
}

/// The same below a key that no setting has: its own name is told, and nothing under it.
#[rstest]
#[case::passwd("passwd")]
#[case::capital_password("Password")]
#[case::admin_key("adminKey")]
#[case::apikeys("apikeys")]
#[case::headers("headers")]
#[case::secret("secret")]
fn keys_below_a_mistyped_setting_are_never_told(#[case] name: &str) {
    let twice = format!("{{{MARK}: 1, {MARK}: 2}}");
    let documents = [
        format!("{{version: 2, {name}: {twice}}}"),
        format!("{{version: 2, connections: {{v: {{type: valkey, {name}: {twice}}}}}}}"),
    ];
    for document in in_turn(documents, name.len()) {
        let told = told_of(&document, BOOTSTRAP);
        assert!(!told.contains(MARK), "{document}\n{told}");
    }
}

/// The same for a connection or an exporter named like a word of the schema.
#[rstest]
#[case::password("password")]
#[case::endpoint("endpoint")]
#[case::addresses("addresses")]
#[case::client("client")]
fn keys_under_schema_words_are_never_told(
    #[values("connections", "exporters", "x.exporters", "x.connections", "a[0]")] name: &str,
    #[case] setting: &str,
) {
    let twice = format!("{{{MARK}: 1, {MARK}: 2}}");
    // the keys directly in a `client` block are option names, which are told
    let below = if setting == "client" {
        format!("{{maxFlushDelay: {twice}}}")
    } else {
        twice.clone()
    };
    let documents = [
        format!(
            "{{version: 2, connections: {{\"{name}\": {{type: valkey, {setting}: {below}}}}}}}"
        ),
        format!(
            "{{version: 2, server: {{collector: {{connections: {{\"{name}\": {{{setting}: {twice}}}}}}}}}}}"
        ),
    ];
    for document in in_turn(documents, name.len().saturating_add(setting.len())) {
        let told = told_of(&document, BOOTSTRAP);
        assert!(!told.contains(MARK), "{document}\n{told}");
    }
}

/// A key spelled like a list index, a number or a path is a key all the same: below a value it is not told.
#[rstest]
#[case::an_index_in_brackets("[0]", "[0]", 0)]
#[case::a_number_in_brackets("[7351]", "7351", 1)]
#[case::a_number("7352", "7352", 2)]
#[case::a_name_with_an_index("zz[7353]", "7353", 3)]
#[case::a_name_with_a_dot("zz7354.b", "7354", 4)]
#[case::a_name_with_a_colon("zz7355: b", "7355", 0)]
fn keys_spelled_like_indices_or_paths_are_never_told(
    #[case] key: &str,
    #[case] told_as: &str,
    // under Miri one place for each key, each place in turn
    #[case] miri_place: usize,
) {
    let places = [
        "%w: {fromEnv: @}",
        "%w: {fromEnv: {a: @}}",
        "password: @",
        "path: @",
        "path: [@]",
    ];
    let twice = format!("{{\"{key}\": 1, \"{key}\": 2}}");
    let (skip, take) = if cfg!(miri) {
        (miri_place, 1)
    } else {
        (0, places.len())
    };
    // the element of the list is told as `[0]` itself
    for place in places
        .iter()
        .skip(skip)
        .take(take)
        .filter(|it| key != "[0]" || !it.contains("[@]"))
    {
        let place = place.replace('@', &twice).replace("%w", WORD_FIELD);
        let document = format!("{{version: 2, connections: {{v: {{type: valkey, {place}}}}}}}");
        let told = told_of(&document, BOOTSTRAP);
        assert!(!told.contains(told_as), "{document}\n{told}");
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
#[rstest]
#[case::bootstrap(true)]
#[case::set_file(false)]
fn the_table_has_the_fields_of_the_readers(#[case] is_bootstrap: bool) {
    let root = if is_bootstrap { BOOTSTRAP } else { SET_FILE };
    // by place, what the readers of every type list there, and the fields of the table
    let mut read = BTreeMap::<String, (BTreeSet<String>, BTreeSet<String>)>::new();
    let mut all = BTreeSet::new();
    let places = places(root);
    // under Miri some of the places of the table, each with the places of every type that reads it
    let ways: BTreeSet<String> = places.iter().map(way).collect();
    let ways = semaffore_testhelpers::sample(ways.into_iter().collect(), 6);
    for place in places.into_iter().filter(|it| ways.contains(&way(it))) {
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
        let told = told_of(&document, root);
        // the key that stands in for the unknown one, told by where it stands
        let before = document
            .split_once(UNKNOWN)
            .map_or_default(|(before, _)| before);
        let line = before.matches('\n').count().saturating_add(1);
        let column = before
            .rsplit('\n')
            .next()
            .unwrap_or_default()
            .chars()
            .count();
        // a quoted key stands at its quote
        let column = column.saturating_add(usize::from(!before.ends_with(['"', '\''])));
        let unknown = format!("unknown field `<name on line {line} column {column}>`");
        let listed: BTreeSet<&str> = told
            .lines()
            .next()
            .into_iter()
            .chain(told.lines())
            .filter(|line| line.contains(&unknown) || line.contains("unknown field,"))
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

/// Aliases that double at each step are not all built again field by field: the reading stops and says so.
#[rstest]
// the file has to pass the reader's probe limit, thousands of readings, so no smaller one reaches the cut
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_reading_of_multiplying_aliases_ends() {
    let mut text = "version: 2\nevaluation:\n  contextEnrichment:\n    a0: &a0 []\n".to_owned();
    for at in 1_u32..31 {
        let below = at.saturating_sub(1);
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

/// Which kind of value a node is.
const fn kind(node: &Node) -> &'static str {
    match node {
        Node::Value => "value",
        Node::Struct { .. } => "settings",
        Node::Map(_) => "names",
        Node::List(_) => "list",
    }
}

#[rstest]
#[case::a_setting(&[schema::Step::Key("connections")], Some("names"))]
#[case::a_chosen_name(&[schema::Step::Key("connections"), schema::Step::Key("mine")], Some("settings"))]
#[case::a_secret_reference(
    &[schema::Step::Key("connections"), schema::Step::Key("mine"), schema::Step::Key("password")],
    Some("settings")
)]
#[case::a_merge_key_is_the_mapping(&[schema::Step::Key("<<")], Some("settings"))]
#[case::an_item_of_no_list_holds_no_data(&[schema::Step::Key("connections"), schema::Step::Item], Some("value"))]
#[case::a_key_beside_a_secret_reference(
    &[schema::Step::Key("connections"), schema::Step::Key("mine"), schema::Step::Key("password"), schema::Step::Key("other")],
    None
)]
#[case::a_key_below_a_value(&[schema::Step::Key("version"), schema::Step::Key("any")], None)]
fn below(#[case] steps: &[schema::Step<'_>], #[case] want: Option<&str>) {
    let got = steps
        .iter()
        .try_fold(BOOTSTRAP, |node, &step| node.below(step));
    assert_eq!(got.map(kind), want);
}

#[rstest]
#[case::a_setting(&[], "connections", true)]
#[case::a_merge_key(&[], "<<", true)]
#[case::no_setting(&[], "zzUnknown", false)]
#[case::any_chosen_name(&["connections"], "zzUnknown", true)]
#[case::nothing_of_a_value(&["version"], "version", false)]
fn knows(#[case] path: &[&str], #[case] key: &str, #[case] want: bool) {
    let node = path
        .iter()
        .try_fold(BOOTSTRAP, |node, &step| node.below(schema::Step::Key(step)));
    assert_eq!(node.map(|node| node.knows(key)), Some(want));
}

#[rstest]
#[case::no_step(&[], 0)]
#[case::every_step_is_known(&[schema::Step::Key("connections"), schema::Step::Key("mine")], 2)]
#[case::up_to_the_first_that_is_not(
    &[schema::Step::Key("version"), schema::Step::Key("any"), schema::Step::Key("more")],
    1
)]
fn told(#[case] steps: &[schema::Step<'_>], #[case] want: usize) {
    assert_eq!(BOOTSTRAP.told(steps.iter().copied()), want);
}
