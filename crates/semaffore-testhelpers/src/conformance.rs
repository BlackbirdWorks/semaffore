//! The rows that every implementation of a port must pass.
//!
//! An adapter test writes the fixture ([`SOURCE_OBJECTS`], or [`SET`], [`PLAIN_KEY`] and [`VERSION_KEY`]) into its
//! store with the store's own client, builds the adapter and calls [`source`] or [`store`]. A failed row panics with
//! its name.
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
use semaffore_core::source::{FolderPage, Source, SourceError};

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
        let listed = match source.list(prefix).await {
            Ok(listed) => listed,
            Err(SourceError::NotFound) => Vec::new(),
            Err(error) => panic!("list, {name}: {error}"),
        };
        let keys: Vec<&str> = listed.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, want, "list, {name}");
    }
}

async fn heads(source: &dyn Source) {
    let cases: [(&str, &str, &[&str]); 3] = [
        ("an object", "conf/a.yaml", &["conf/a.yaml"]),
        ("only the start of a key", "conf/a", &[]),
        ("a missing object", "conf/none.yaml", &[]),
    ];
    for (name, key, want) in cases {
        let found = match source.head(key).await.0 {
            Ok(found) => found,
            Err(SourceError::NotFound) => Vec::new(),
            Err(error) => panic!("head, {name}: {error}"),
        };
        let keys: Vec<&str> = found.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, want, "head, {name}");
    }
}

async fn reads(source: &dyn Source) {
    for (key, body) in SOURCE_OBJECTS {
        let read = source.read(key).await;
        let object = read.unwrap_or_else(|error| panic!("read {key}: {error}"));
        assert_eq!(
            (object.key.as_str(), object.body.as_slice()),
            (key, body.as_bytes()),
            "read {key}"
        );
        // the loader reads an object again only when the listed stamp changes
        let listed = source.head(key).await.0.unwrap_or_default();
        let listed: Vec<_> = listed.iter().map(|o| (&o.version, o.size)).collect();
        let size = u64::try_from(body.len()).ok();
        assert!(
            matches!(listed.as_slice(), [(version, told)]
                if **version == object.version && (told.is_none() || *told == size)),
            "stamp and size of {key}: listed {listed:?}, read {:?}",
            object.version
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
        let page: Result<FolderPage, SourceError> =
            source.list_folder("conf/", token.as_deref()).await;
        let page = page.unwrap_or_else(|error| panic!("list_folder: {error}"));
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
    let value = value.unwrap_or_else(|error| panic!("version: {error}"));
    assert!(value.is_some(), "version: a key that exists has a token");
    assert_eq!(
        store.version(key).await,
        Ok(value.clone()),
        "version, again"
    );
    assert_eq!(store.version(MISSING).await, Ok(None), "version, missing");
    let keys = [key.to_owned(), MISSING.to_owned()];
    let watched = store.watch(&keys, &[MISSING.to_owned()]).await;
    assert_eq!(
        watched.map(|read| (read.versions, read.meta)),
        Ok((vec![Ok(value), Ok(None)], vec![MetaRead::Absent])),
        "watch"
    );
}
