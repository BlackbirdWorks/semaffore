//! Flag files outside the prefix of every source cost requests by their folder, not by their file (semaphore
//! `polling`: `list_test.go` `FlagFilesOutsideTheSources_*`, `ratelimit_carry_test.go`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::ratelimit::{Elapsed, Limited};
use semaffore_core::source::{
    BoxFuture, FolderPage, Object, ObjectInfo, Source, SourceError, Version,
};
use semaffore_core::state::{Registry, Status};

const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Lists, heads and reads that reached the store.
type Counts = (u64, u64, u64);

#[derive(Default)]
struct Store {
    objects: Mutex<BTreeMap<String, String>>,
    page: usize,
    lists: AtomicU64,
    heads: AtomicU64,
    gets: AtomicU64,
}

impl Store {
    fn paged(page: usize) -> Arc<Self> {
        Arc::new(Self {
            page,
            ..Self::default()
        })
    }

    fn put(&self, key: &str, body: &str) {
        lock(&self.objects).insert(key.to_owned(), body.to_owned());
    }

    fn counts(&self) -> Counts {
        (
            self.lists.load(Ordering::SeqCst),
            self.heads.load(Ordering::SeqCst),
            self.gets.load(Ordering::SeqCst),
        )
    }

    /// The flag files `<dir>f-<n>.yaml`, and their keys.
    fn flag_files(&self, dir: &str, count: usize) -> Vec<String> {
        (0..count)
            .map(|i| {
                let key = format!("{dir}f-{i:03}.yaml");
                self.put(&key, &FLAG.replace("f:", &format!("f{}-{i}:", dir.len())));
                key
            })
            .collect()
    }

    fn set(&self, name: &str, keys: &[String]) {
        let entries = keys
            .iter()
            .map(|k| format!("  - {{key: {k}}}\n"))
            .collect::<Vec<_>>()
            .concat();
        self.put(
            &format!("sets/{name}.yaml"),
            &format!("apiKeys: [key-{name}]\nflags:\n{entries}"),
        );
    }

    fn info(key: &str, body: &str) -> ObjectInfo {
        ObjectInfo {
            key: key.to_owned(),
            version: Version::new(body),
            size: u64::try_from(body.len()).ok(),
            modified: None,
        }
    }
}

struct Shared(Arc<Store>);

impl Source for Shared {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.0.lists.fetch_add(1, Ordering::SeqCst);
            Ok(lock(&self.0.objects)
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| Store::info(key, body))
                .collect())
        })
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            self.0.heads.fetch_add(1, Ordering::SeqCst);
            let found = lock(&self.0.objects)
                .get(key)
                .map(|body| Store::info(key, body));
            (Ok(found.into_iter().collect()), false)
        })
    }

    fn lists_folders(&self) -> bool {
        true
    }

    fn list_folder<'a>(
        &'a self,
        folder: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        Box::pin(async move {
            self.0.lists.fetch_add(1, Ordering::SeqCst);
            let mut entries: Vec<ObjectInfo> = lock(&self.0.objects)
                .iter()
                .filter(|(key, _)| {
                    key.strip_prefix(folder)
                        .is_some_and(|rest| !rest.contains('/'))
                        && token.is_none_or(|after| key.as_str() > after)
                })
                .take(self.0.page.saturating_add(1))
                .map(|(key, body)| Store::info(key, body))
                .collect();
            let more = entries.len() > self.0.page;
            entries.truncate(self.0.page);
            let next = entries.last().filter(|_| more).map(|o| o.key.clone());
            Ok(FolderPage { entries, next })
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.0.gets.fetch_add(1, Ordering::SeqCst);
            let body = lock(&self.0.objects)
                .get(key)
                .cloned()
                .ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(body.clone()),
                body: body.into_bytes(),
            })
        })
    }
}

/// Seconds that the test moves.
#[derive(Clone, Default)]
struct Clock(Arc<AtomicU64>);

impl Elapsed for Clock {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

struct Rig {
    store: Arc<Store>,
    loader: Loader,
    registry: Arc<Registry>,
    clock: Clock,
}

impl Rig {
    fn new(store: &Arc<Store>, limit: Option<u32>) -> Self {
        let clock = Clock::default();
        let shared = Shared(Arc::clone(store));
        let source: Arc<dyn Source> = match limit {
            Some(limit) => Arc::new(Limited::new(shared, limit, clock.clone())),
            None => Arc::new(shared),
        };
        let registry = Arc::new(Registry::new());
        let config = LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: vec![SetSource {
                connection: "c".to_owned(),
                prefix: Some("sets/".to_owned()),
                key: None,
            }],
            default_set: None,
        };
        let loader = Loader::new(
            config,
            BTreeMap::from([("c".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::new(Status::new()),
        );
        Self {
            store: Arc::clone(store),
            loader,
            registry,
            clock,
        }
    }

    /// One pass a second after the last one: the requests it made.
    async fn pass(&mut self) -> Counts {
        let before = self.store.counts();
        self.loader.pass().await;
        self.clock.0.fetch_add(1, Ordering::SeqCst);
        let after = self.store.counts();
        (
            after.0.saturating_sub(before.0),
            after.1.saturating_sub(before.1),
            after.2.saturating_sub(before.2),
        )
    }

    /// The flags of every served set together.
    fn flags(&self) -> usize {
        self.registry.load().sets().map(|set| set.flags.len()).sum()
    }
}

#[tokio::test]
async fn requests_per_pass_go_by_folder() {
    struct Case {
        name: &'static str,
        folders: usize,
        files: usize,
        first: Counts,
        unchanged: Counts,
    }
    let cases = [
        Case {
            name: "100 files in one folder",
            folders: 1,
            files: 100,
            first: (2, 0, 101),
            unchanged: (2, 0, 0),
        },
        Case {
            name: "100 files in 10 folders",
            folders: 10,
            files: 10,
            first: (11, 0, 101),
            unchanged: (11, 0, 0),
        },
        Case {
            name: "1 file in each of 100 folders",
            folders: 100,
            files: 1,
            first: (1, 100, 101),
            unchanged: (1, 100, 0),
        },
    ];
    for case in cases {
        let store = Store::paged(1000);
        let keys: Vec<String> = (0..case.folders)
            .flat_map(|d| store.flag_files(&format!("flags/d{d:03}/"), case.files))
            .collect();
        store.set("s", &keys);
        let mut rig = Rig::new(&store, None);
        assert_eq!(rig.pass().await, case.first, "{}: first", case.name);
        assert_eq!(rig.pass().await, case.unchanged, "{}: again", case.name);
    }
}

/// A folder with more foreign keys than two pages cover: its wanted keys are asked for alone.
fn crowded() -> (Arc<Store>, Vec<String>) {
    let store = Store::paged(10);
    for i in 0..50 {
        store.put(&format!("flags/foreign-{i:05}.yaml"), FLAG);
    }
    let keys: Vec<String> = (1..=3).map(|i| format!("flags/wanted-{i}.yaml")).collect();
    for (i, key) in keys.iter().enumerate() {
        store.put(key, &FLAG.replace("f:", &format!("w{i}:")));
    }
    store.set("s", &keys);
    (store, keys)
}

#[tokio::test]
async fn a_folder_is_listed_for_two_pages_at_most_and_then_asked_by_key() {
    let (store, keys) = crowded();
    let mut rig = Rig::new(&store, None);
    assert_eq!(rig.pass().await, (3, 3, 4), "first");
    assert_eq!(rig.pass().await, (1, 3, 0), "not listed again");
    // no flag set file names a key of the folder: it is forgotten
    store.set("s", &[]);
    rig.pass().await;
    store.set("s", &keys);
    let (lists, heads, _) = rig.pass().await;
    assert_eq!((lists, heads), (3, 3), "listed again");
}

#[tokio::test]
async fn a_folder_that_shrank_goes_back_to_one_listing_after_ten_passes() {
    let (store, _) = crowded();
    let mut rig = Rig::new(&store, None);
    assert_eq!(rig.pass().await, (3, 3, 4), "pass 1");
    lock(&store.objects).retain(|key, _| !key.starts_with("flags/foreign-"));
    for pass in 2..=12 {
        let want = match pass {
            11 | 12 => (2, 0, 0),
            _ => (1, 3, 0),
        };
        assert_eq!(rig.pass().await, want, "pass {pass}");
    }
}

#[tokio::test]
async fn the_listing_stops_when_every_wanted_key_was_seen() {
    struct Case {
        name: &'static str,
        other: bool,
        want: (u64, u64),
    }
    let cases = [
        Case {
            name: "every wanted key is on the first page",
            other: false,
            want: (2, 0),
        },
        Case {
            name: "a wanted key that the pages do not show",
            other: true,
            want: (3, 1),
        },
    ];
    for case in cases {
        let store = Store::paged(2);
        let keys = ["flags/a.yaml".to_owned(), "flags/b.yaml".to_owned()];
        for (i, key) in keys.iter().enumerate() {
            store.put(key, &FLAG.replace("f:", &format!("k{i}:")));
        }
        for i in 0..10 {
            store.put(&format!("flags/z-{i}.yaml"), FLAG);
        }
        store.set("s", &keys);
        if case.other {
            store.set(
                "t",
                &["flags/a.yaml".to_owned(), "flags/gone.yaml".to_owned()],
            );
        }
        let (lists, heads, _) = Rig::new(&store, None).pass().await;
        assert_eq!((lists, heads), case.want, "{}", case.name);
    }
}

#[tokio::test]
async fn a_folder_listing_has_no_sub_folders() {
    struct Case {
        name: &'static str,
        dir: &'static str,
        below: &'static str,
    }
    let cases = [
        Case {
            name: "a folder",
            dir: "flags/",
            below: "flags/sub-",
        },
        Case {
            name: "the root of the bucket",
            dir: "",
            below: "deep-",
        },
    ];
    for case in cases {
        let store = Store::paged(10);
        for i in 0..100 {
            store.put(&format!("{}{}/k-{i}.yaml", case.below, i % 5), FLAG);
        }
        let keys: Vec<String> = (1..=3).map(|i| format!("{}w-{i}.yaml", case.dir)).collect();
        for (i, key) in keys.iter().enumerate() {
            store.put(key, &FLAG.replace("f:", &format!("w{i}:")));
        }
        store.set("s", &keys);
        let mut rig = Rig::new(&store, None);
        assert_eq!(rig.pass().await, (2, 0, 4), "{}", case.name);
        assert_eq!(rig.flags(), 3, "{}", case.name);
        assert_eq!(rig.pass().await, (2, 0, 0), "{}: again", case.name);
    }
}

#[tokio::test]
async fn a_key_under_a_listed_prefix_costs_no_request_of_its_own() {
    let store = Store::paged(1000);
    let mut keys = store.flag_files("flags/", 3);
    keys.push("other/x.yaml".to_owned());
    store.put("other/x.yaml", &FLAG.replace("f:", "x:"));
    store.set("a", &keys);
    store.put(
        "sets/b.yaml",
        "apiKeys: [key-b]\nflags:\n  - {prefix: flags/}\n",
    );
    let mut rig = Rig::new(&store, None);
    rig.pass().await;
    assert_eq!(rig.pass().await, (2, 1, 0));
}

#[tokio::test]
async fn a_refused_page_leaves_the_keys_of_the_folder_for_later() {
    struct Case {
        name: &'static str,
        limit: u32,
        want: Counts,
    }
    let cases = [
        Case {
            name: "the first page of the folder is refused",
            limit: 2,
            want: (1, 0, 1),
        },
        Case {
            name: "the second page of the folder is refused",
            limit: 3,
            want: (2, 0, 1),
        },
    ];
    for case in cases {
        let store = Store::paged(2);
        let keys = store.flag_files("flags/", 3);
        store.set("s", &keys);
        let mut rig = Rig::new(&store, Some(case.limit));
        assert_eq!(rig.pass().await, case.want, "{}", case.name);
        assert_eq!(rig.flags(), 0, "{}", case.name);
    }
}

#[tokio::test]
async fn a_cut_folder_scan_goes_on_from_its_page() {
    const SETS: usize = 4;
    // the listing of the sets, their files, two pages of the folder and the flag files
    let requests: u64 = 11;
    for limit in [1_u32, 2, 3] {
        let store = Store::paged(2);
        for i in 0..SETS {
            let key = format!("flags/f-{i:03}.yaml");
            store.put(&key, &FLAG.replace("f:", &format!("f{i}:")));
            store.set(&format!("s-{i:03}"), &[key]);
        }
        let mut rig = Rig::new(&store, Some(limit));
        let (mut passes, mut made): (u64, Counts) = (0, (0, 0, 0));
        while rig.flags() < SETS && passes < 40 {
            let got = rig.pass().await;
            made = (
                made.0.saturating_add(got.0),
                made.1.saturating_add(got.1),
                made.2.saturating_add(got.2),
            );
            passes = passes.saturating_add(1);
        }
        assert_eq!(made, (3, 0, 8), "limit {limit}: each page once, no probe");
        assert_eq!(passes, requests.div_ceil(u64::from(limit)), "limit {limit}");
        let served: BTreeSet<String> = rig
            .registry
            .load()
            .sets()
            .map(|set| format!("{:?}", set.name))
            .collect();
        assert_eq!(served.len(), SETS, "limit {limit}");
    }
}

// semaphore `TestSource_Poll_PrefixFailures` "a prefix with too many keys" (`resolvePrefix`): the cap counts every key
// of the listing, and it is the problem of the flag set file, which keeps what it served
#[tokio::test]
async fn a_prefix_of_a_flag_set_file_holds_1000_keys_at_most() {
    let store = Store::paged(1000);
    store.flag_files("flags/", 999);
    store.put("flags/notes.txt", "not a flag file");
    store.put(
        "sets/a.yaml",
        "apiKeys: [key-a]\nflags:\n  - {prefix: flags/}\n",
    );
    let mut rig = Rig::new(&store, None);

    rig.pass().await;
    assert_eq!(rig.flags(), 999, "1000 keys");

    // one more key, and one flag less in a file that would show a rebuild
    store.put("flags/more.txt", "not a flag file");
    store.put("flags/f-000.yaml", "");
    let (_, _, reads) = rig.pass().await;
    assert_eq!((rig.flags(), reads), (999, 0), "1001 keys");

    let mut fresh = Rig::new(&store, None);
    let (_, _, reads) = fresh.pass().await;
    assert_eq!((fresh.flags(), reads), (0, 1), "never served");
}

#[tokio::test]
async fn an_over_bound_prefix_keeps_the_last_good_copies_of_the_set() {
    let store = Store::paged(1000);
    store.put("own/a.yaml", &FLAG.replace("f:", "a:"));
    store.put("flags/p.yaml", &FLAG.replace("f:", "p:"));
    store.put(
        "sets/s.yaml",
        "apiKeys: [key-s]\nflags:\n  - {key: own/a.yaml}\n  - {prefix: flags/}\n",
    );
    let mut rig = Rig::new(&store, None);
    rig.pass().await;
    assert_eq!(rig.flags(), 2, "both served");

    let extra = store.flag_files("flags/", 1000);
    rig.pass().await;
    assert_eq!(rig.flags(), 2, "held over the bound");

    // the prefix shrinks and the named file fails on the same pass
    lock(&store.objects).retain(|key, _| !extra.contains(key));
    store.put("own/a.yaml", "not: [a flag file");
    rig.pass().await;
    assert_eq!(rig.flags(), 2, "the last good a.yaml stands in");
}

#[tokio::test]
async fn a_folder_scan_cut_by_the_limit_keeps_its_two_page_bound() {
    for limit in [1_u32, 2, 3] {
        let (store, _) = crowded();
        let mut rig = Rig::new(&store, Some(limit));
        let mut made: Counts = (0, 0, 0);
        for _ in 0..40 {
            let got = rig.pass().await;
            made = (
                made.0.saturating_add(got.0),
                made.1.saturating_add(got.1),
                made.2.saturating_add(got.2),
            );
            if rig.flags() == 3 {
                break;
            }
        }
        // the listing of the sets and two pages, then each key alone
        assert_eq!((rig.flags(), made), (3, (3, 3, 4)), "limit {limit}");
    }
}

#[tokio::test]
async fn a_prefix_over_its_bound_is_listed_once_for_every_set_that_names_it() {
    let store = Store::paged(1000);
    store.flag_files("flags/", 1001);
    for name in ["a", "b", "c"] {
        store.put(
            &format!("sets/{name}.yaml"),
            &format!("apiKeys: [key-{name}]\nflags:\n  - {{prefix: flags/}}\n"),
        );
    }
    let mut rig = Rig::new(&store, None);
    let (lists, _, _) = rig.pass().await;
    assert_eq!(lists, 2, "the sets and the prefix");
    let (lists, _, _) = rig.pass().await;
    assert_eq!(lists, 2, "asked again at the next round");
}

// semaphore `resolveAll` and `TestSource_Poll_Problems`: a flag set file lists 1000 flag and segments files and 16
// `prefix` entries at most; one over a bound is refused as a whole, and nothing of it is asked for
#[tokio::test]
async fn a_flag_set_file_over_a_bound_is_refused_without_a_request() {
    let keys = |count: usize| {
        (0..count)
            .map(|i| format!("  - {{key: flags/f-{i}.yaml}}\n"))
            .collect::<Vec<_>>()
            .concat()
    };
    let prefixes = |count: usize| {
        (0..count)
            .map(|i| format!("  - {{prefix: p{i}/}}\n"))
            .collect::<Vec<_>>()
            .concat()
    };
    // the lists and reads of the store, and the problem told; `(1, 1)` is the listing of the sets and the set file
    let cases = [
        ("1000 files", format!("flags:\n{}", keys(1000)), None),
        (
            "1001 files",
            format!("flags:\n{}", keys(1001)),
            Some("the file lists more than 1000 flag files and segments files"),
        ),
        (
            "flag files and segments files count together",
            format!("flags:\n{}segments:\n{}", keys(1000), keys(1)),
            Some("the file lists more than 1000 flag files and segments files"),
        ),
        ("16 prefixes", format!("flags:\n{}", prefixes(16)), None),
        (
            "17 prefixes",
            format!("flags:\n{}segments:\n{}", prefixes(16), prefixes(1)),
            Some("the file has more than 16 prefix entries"),
        ),
    ];
    for (name, entries, problem) in cases {
        let log = semaffore_testhelpers::capture_logs();
        let store = Store::paged(1000);
        store.put("sets/a.yaml", &format!("apiKeys: [key-a]\n{entries}"));
        let mut rig = Rig::new(&store, None);
        let (lists, heads, reads) = rig.pass().await;
        assert_eq!(
            (lists, heads, reads) == (1, 0, 1),
            problem.is_some(),
            "{name}: {lists} {heads} {reads}"
        );
        if let Some(problem) = problem {
            // a problem is told once it is seen twice
            rig.pass().await;
            assert_eq!(log.lines_with(problem), 1, "{name}: {}", log.text());
        }
    }
}

/// Go `TestSource_Poll_MissingFileBackoff`: a key that the store says is missing is asked for after two passes, then
/// four, then eight, and at once when its flag set file changes. It is never read.
#[tokio::test]
async fn a_missing_file_is_asked_for_less_often_until_its_set_file_changes() {
    let store = Store::paged(1000);
    store.set("a", &["elsewhere/a.yaml".to_owned()]);
    let mut rig = Rig::new(&store, None);
    let mut heads = Vec::new();
    let mut gets = Vec::new();
    for _ in 0..16 {
        let counts = rig.pass().await;
        heads.push(counts.1);
        gets.push(counts.2);
    }
    assert_eq!(heads, [1, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0]);
    // the flag set file alone, once
    assert_eq!(gets.iter().sum::<u64>(), 1);
    store.put(
        "sets/a.yaml",
        "# changed\napiKeys: [key-a]\nflags:\n  - {key: elsewhere/a.yaml}\n",
    );
    assert_eq!(rig.pass().await.1, 1, "the set file changed");
    store.put("elsewhere/a.yaml", FLAG);
    store.put(
        "sets/a.yaml",
        "apiKeys: [key-a]\nflags:\n  - {key: elsewhere/a.yaml}\n",
    );
    assert_eq!(rig.pass().await, (1, 1, 2), "found again");
    assert_eq!(rig.flags(), 1);
}

/// Go `TestSource_Poll_FlagFilesOutsideTheSources_BackoffKeepsTheFolder`: while the flag set waits for its missing
/// files the folder is not forgotten: they are asked for by key, never paged through again.
#[tokio::test]
async fn the_wait_for_a_missing_file_keeps_the_folder_asked_by_key() {
    let store = Store::paged(1000);
    let _ = store.flag_files("flags/foreign-", 3000);
    store.set(
        "s",
        &[
            "flags/missing-1.yaml".to_owned(),
            "flags/missing-2.yaml".to_owned(),
        ],
    );
    let mut rig = Rig::new(&store, None);
    assert_eq!(
        rig.pass().await,
        (3, 2, 1),
        "the source, two pages, two keys"
    );
    for round in 2..=12 {
        let (lists, heads, _) = rig.pass().await;
        assert_eq!(lists, 1, "pass {round}: the source only, never the folder");
        assert!(heads == 0 || heads == 2, "pass {round}: {heads}");
    }
}
