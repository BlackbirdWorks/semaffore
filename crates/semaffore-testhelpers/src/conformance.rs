//! The rows that every implementation of a port must pass.
//!
//! An adapter test writes the fixture ([`SOURCE_OBJECTS`], or [`SET`], [`PLAIN_KEY`] and [`VERSION_KEY`]) into its
//! store with the store's own client, builds the adapter and calls [`source`] or [`store`]; a usage sink is given an
//! empty store and a way to read a count back ([`usage_sink`]). A failed row panics with its name.
//!
//! # Examples
//!
//! ```
//! use std::collections::HashMap;
//!
//! use semaffore_testhelpers::{MemoryStore, conformance};
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! let store = MemoryStore::new();
//! store.put_set(conformance::SET, &conformance::MEMBERS);
//! store.put_key(conformance::PLAIN_KEY);
//! let (key, value) = conformance::VERSION_KEY;
//! store.put_version(key, value);
//! conformance::store(&store).await;
//! # });
//! ```

use std::collections::HashSet;

use semaffore_core::segments::{Command, MetaRead, Reply, Store};
use semaffore_core::source::{ObjectInfo, Source, SourceError};
use semaffore_core::usage::{UsageRecord, UsageSink};

/// The objects of a source under test, key and body.
pub const SOURCE_OBJECTS: [(&str, &str); 5] = [
    ("conf/a.yaml", "first"),
    ("conf/b.yaml", "second, longer"),
    ("conf/sub/c.yaml", "third"),
    ("confx.yaml", "fourth"),
    ("other/d.yaml", "fifth"),
];

/// The set of a segment store under test, and its [`MEMBERS`].
pub const SET: &str = "conformance:set";
/// The members of [`SET`].
pub const MEMBERS: [&str; 2] = ["ann", "bob"];
/// A key that exists (a member key of the keys layout); its value does not matter.
pub const PLAIN_KEY: &str = "conformance:key";
/// A version key and the value to write to it.
pub const VERSION_KEY: (&str, &str) = ("conformance:version", "7");
const MISSING: &str = "conformance:missing";

/// The last use of every record that [`usage_sink`] writes: 2099-12-31T23:59:59Z, so no retention removes a count
/// under a row. A sink that takes a clock is given this time.
pub const USAGE_AT: i64 = 4_102_444_799;

/// The rows of [`UsageSink`], over an empty store. `read` answers the count the store holds for a flag set and a flag,
/// none when it holds none.
///
/// # Examples
///
/// ```
/// use semaffore_testhelpers::{MemoryUsageSink, conformance};
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let sink = MemoryUsageSink::default();
/// conformance::usage_sink(&sink, |flag_set, flag| {
///     let total = sink.totals().get(&(flag_set.to_owned(), flag.to_owned())).copied();
///     total.and_then(|total| u64::try_from(total).ok())
/// })
/// .await;
/// # });
/// ```
///
/// # Panics
///
/// When a row fails.
pub async fn usage_sink(sink: &dyn UsageSink, read: impl Fn(&str, &str) -> Option<u64>) {
    let record = |flag_set: &str, flag: &str, count: i64| UsageRecord {
        flag_set: flag_set.to_owned(),
        flag: flag.to_owned(),
        count,
        last_used: USAGE_AT,
    };
    assert!(!sink.kind().is_empty(), "the sink names its kind");
    assert_eq!(read("conformance-a", "one"), None, "the store is empty");
    let batches = [
        vec![
            record("conformance-a", "one", 2),
            record("conformance-a", "two", 3),
        ],
        vec![record("conformance-a", "one", 5)],
        vec![record("conformance-b", "one", 7)],
    ];
    for batch in &batches {
        assert_eq!(sink.export(batch, 0).await, Ok(()), "{batch:?}");
    }
    for (name, flag_set, flag, want) in [
        (
            "counts of two batches add up",
            "conformance-a",
            "one",
            Some(7),
        ),
        (
            "every record of a batch is written",
            "conformance-a",
            "two",
            Some(3),
        ),
        ("flag sets are apart", "conformance-b", "one", Some(7)),
        (
            "a flag never counted has none",
            "conformance-b",
            "two",
            None,
        ),
    ] {
        assert_eq!(read(flag_set, flag), want, "{name}");
    }
}

/// The rows of [`Source`], over [`SOURCE_OBJECTS`].
///
/// # Panics
///
/// When a row fails.
pub async fn source(source: &dyn Source) {
    listings(source).await;
    heads(source).await;
    reads(source).await;
    if source.lists_folders() {
        folders(source).await;
    }
}

/// The keys of an answer; a source may say [`SourceError::NotFound`] for an empty one.
fn keys(found: Result<Vec<ObjectInfo>, SourceError>) -> Result<Vec<String>, SourceError> {
    match found {
        Ok(found) => Ok(found.into_iter().map(|o| o.key).collect()),
        Err(SourceError::NotFound) => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

fn owned(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).to_owned()).collect()
}

async fn listings(source: &dyn Source) {
    let cases: [(&str, &str, &[&str]); 4] = [
        (
            "everything, sorted",
            "",
            &[
                "conf/a.yaml",
                "conf/b.yaml",
                "conf/sub/c.yaml",
                "confx.yaml",
                "other/d.yaml",
            ],
        ),
        (
            "a folder",
            "conf/",
            &["conf/a.yaml", "conf/b.yaml", "conf/sub/c.yaml"],
        ),
        (
            "a plain string prefix",
            "conf",
            &[
                "conf/a.yaml",
                "conf/b.yaml",
                "conf/sub/c.yaml",
                "confx.yaml",
            ],
        ),
        ("nothing below the prefix", "none/", &[]),
    ];
    for (name, prefix, want) in cases {
        let listed = keys(source.list(prefix).await);
        assert_eq!(listed, Ok(owned(want)), "list, {name}");
    }
}

async fn heads(source: &dyn Source) {
    let cases: [(&str, &str, &[&str]); 3] = [
        ("an object", "conf/a.yaml", &["conf/a.yaml"]),
        ("only the start of a key", "conf/a", &[]),
        ("a missing object", "conf/none.yaml", &[]),
    ];
    for (name, key, want) in cases {
        let found = keys(source.head(key).await.0);
        assert_eq!(found, Ok(owned(want)), "head, {name}");
    }
}

async fn reads(source: &dyn Source) {
    for (key, body) in SOURCE_OBJECTS {
        let read = source.read(key).await;
        assert_eq!(
            read.as_ref().map(|o| (o.key.as_str(), o.body.as_slice())),
            Ok((key, body.as_bytes())),
            "read {key}"
        );
        let stamp = read.ok().map(|o| o.version);
        // the loader reads an object again only when the listed stamp changes
        let listed = source.head(key).await.0.unwrap_or_default();
        let listed: Vec<_> = listed.iter().map(|o| (&o.version, o.size)).collect();
        let size = u64::try_from(body.len()).ok();
        assert!(
            matches!(listed.as_slice(), [(version, told)]
                if Some(*version) == stamp.as_ref() && (told.is_none() || *told == size)),
            "stamp and size of {key}: listed {listed:?}, read {stamp:?}"
        );
    }
    assert_eq!(
        source.read("conf/none.yaml").await.map(|o| o.key),
        Err(SourceError::NotFound),
        "read, a missing object"
    );
}

async fn folders(source: &dyn Source) {
    let (mut keys, mut token) = (Vec::new(), None::<String>);
    loop {
        let page = source.list_folder("conf/", token.as_deref()).await;
        assert!(page.is_ok(), "list_folder: {page:?}");
        let page = page.unwrap_or_default();
        keys.extend(page.entries.into_iter().map(|o| o.key));
        token = page.next;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(keys, ["conf/a.yaml", "conf/b.yaml"], "list_folder");
}

/// The rows of [`Store`], over [`SET`], [`PLAIN_KEY`] and [`VERSION_KEY`].
///
/// # Panics
///
/// When a row fails.
pub async fn store(store: &dyn Store) {
    lookups(store).await;
    sets(store).await;
    versions(store).await;
}

async fn lookups(store: &dyn Store) {
    let ids = |ids: &[&str]| ids.iter().map(|id| (*id).to_owned()).collect();
    let exists = |key: &str| Command::Exists {
        key: key.to_owned(),
    };
    let commands = [
        Command::Members {
            key: SET.to_owned(),
            ids: ids(&["ann", "zed", "bob"]),
        },
        exists(SET),
        exists(MISSING),
        Command::Members {
            key: MISSING.to_owned(),
            ids: ids(&["ann"]),
        },
        exists(PLAIN_KEY),
    ];
    assert_eq!(
        store.round_trip(&commands).await,
        Ok(vec![
            Ok(Reply::Flags(vec![true, false, true])),
            Ok(Reply::Exists(true)),
            Ok(Reply::Exists(false)),
            Ok(Reply::Flags(vec![false])),
            Ok(Reply::Exists(true)),
        ]),
        "round_trip: one reply for each command and each id, in order"
    );
}

async fn sets(store: &dyn Store) {
    let members: HashSet<String> = MEMBERS.iter().map(|id| (*id).to_owned()).collect();
    assert_eq!(store.members(SET).await, Ok(Some(members)), "members");
    assert_eq!(store.members(MISSING).await, Ok(None), "members, missing");
    // a store that cannot count answers `None`
    let size = store.size(SET).await;
    assert!(matches!(size, Ok(None | Some(2))), "size: {size:?}");
    let size = store.size(MISSING).await;
    assert!(
        matches!(size, Ok(None | Some(0))),
        "size, missing: {size:?}"
    );
}

async fn versions(store: &dyn Store) {
    let (key, _) = VERSION_KEY;
    // the token is the store's own: it is only compared with what the same store answered before
    let value = store.version(key).await;
    assert!(
        matches!(value, Ok(Some(_))),
        "version: a key that exists has a token, got {value:?}"
    );
    assert_eq!(store.version(key).await, value, "version, again");
    assert_eq!(store.version(MISSING).await, Ok(None), "version, missing");
    let keys = [key.to_owned(), MISSING.to_owned()];
    let watched = store.watch(&keys, &[MISSING.to_owned()]).await;
    assert_eq!(
        watched.map(|read| (read.versions, read.meta)),
        Ok((vec![value.clone(), Ok(None)], vec![MetaRead::Absent])),
        "watch"
    );
}
