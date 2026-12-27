//! Flag set files of one name.

use super::*;

/// No flag.
const NONE: [&str; 0] = [];

const LOSER_KEY: &str = "bG9zZXIta2V5";

fn loser_key() -> String {
    let key = String::from_utf8(BASE64.decode(LOSER_KEY).unwrap_or_default()).unwrap_or_default();
    assert!(!key.is_empty(), "the key decodes");
    key
}

/// A flag set file that names `x` and one flag file, with an API key or public.
fn file_of_x(key: Option<&str>, flags: &str) -> String {
    let access = key.map_or_else(
        || "public: true".to_owned(),
        |key| format!("apiKeys: [{key}]"),
    );
    format!("name: x\n{access}\nflags:\n  - key: {flags}\n")
}

fn flag_named(flag: &str) -> String {
    format!("{flag}:\n  variations: {{a: true}}\n  defaultRule: {{variation: a}}\n")
}

/// The flags that a request with the key, or without one, gets.
fn flags_behind(registry: &Registry, key: Option<&str>) -> Vec<String> {
    let snapshot = registry.load();
    let set = key.map_or_else(|| snapshot.public(), |key| snapshot.resolve(key));
    set.map_or_default(|set| set.flags.keys().cloned().collect())
}

/// One way for two files of one name to lose their winner.
struct LostName {
    name: &'static str,
    /// Whether the file that loses has its API key at first, and whether it has one when the winner goes.
    keyed: (bool, bool),
    /// The winner has no API key.
    public_winner: bool,
    /// The loser is given its key again before the winner goes.
    again: bool,
    /// The flags behind the key of the loser and without a key, once the winner is gone.
    want: (&'static [&'static str], &'static [&'static str]),
}

const fn lost_name_cases() -> [LostName; 5] {
    [
        LostName {
            name: "keyed, as it was",
            public_winner: false,
            again: false,
            keyed: (true, true),
            want: (&["lo-flag"], &[]),
        },
        LostName {
            name: "public, as it was",
            public_winner: false,
            again: false,
            keyed: (false, false),
            want: (&[], &["lo-flag"]),
        },
        LostName {
            name: "read under its key, public now",
            public_winner: false,
            again: false,
            keyed: (true, false),
            want: (&[], &[]),
        },
        LostName {
            name: "read under its key, public for a while",
            keyed: (true, false),
            public_winner: false,
            again: true,
            want: (&[], &[]),
        },
        LostName {
            name: "keyed, the winner public",
            keyed: (true, true),
            public_winner: true,
            again: false,
            want: (&["lo-flag"], &[]),
        },
    ]
}

/// Two files of one place name one flag set (semaphore keeps the last good content of each file, `unit.good` and
/// `lastGood`): when the winner goes while the flag file of the other does not parse, what the other served before is
/// served again. Content read under API keys is never served without one.
#[tokio::test]
async fn a_file_that_lost_its_name_keeps_its_own_last_good_content() {
    let (winner_key, key) = (set_key(), loser_key());
    for case in lost_name_cases() {
        let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
        put(&files, "lo.yaml", &flag_named("lo-flag"));
        put(&files, "hi.yaml", &flag_named("hi-flag"));
        let access = |keyed: bool| keyed.then_some(key.as_str());
        put(
            &files,
            "one/b.yaml",
            &file_of_x(access(case.keyed.0), "lo.yaml"),
        );
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        assert_eq!(
            flags_behind(&registry, access(case.keyed.0)),
            ["lo-flag"],
            "{}: served first",
            case.name
        );

        let own_files = listed(&status);

        let by_winner = (!case.public_winner).then_some(winner_key.as_str());
        let winner = file_of_x(by_winner, "hi.yaml");
        put(&files, "one/a.yaml", &winner);
        steps.pass().await;
        let served = flags_behind(&registry, by_winner);
        assert_eq!(served, ["hi-flag"], "{}: the winner", case.name);

        if case.keyed.0 != case.keyed.1 {
            put(
                &files,
                "one/b.yaml",
                &file_of_x(access(case.keyed.1), "lo.yaml"),
            );
            steps.pass().await;
        }
        put(&files, "lo.yaml", "lo-flag: [");
        steps.pass().await;
        if case.again {
            let text = file_of_x(access(true), "lo.yaml");
            put(&files, "one/b.yaml", &text);
            steps.pass().await;
        }
        lock(&files.files).remove("one/a.yaml");
        for pass in ["first", "second"] {
            steps.pass().await;
            let got = (
                flags_behind(&registry, Some(&key)),
                flags_behind(&registry, None),
            );
            assert_eq!(got.0, case.want.0, "{}, {pass}: by key", case.name);
            assert_eq!(got.1, case.want.1, "{}, {pass}: no key", case.name);
            let gone = flags_behind(&registry, Some(&winner_key));
            assert_eq!(gone, NONE, "{}, {pass}: the winner's key", case.name);
            // `/info` lists the files of what is served, not those of the winner that went
            if case.want != (&[], &[]) {
                assert_eq!(listed(&status), own_files, "{}, {pass}: /info", case.name);
            }
        }

        put(&files, "one/a.yaml", &winner);
        steps.pass().await;
        let served = flags_behind(&registry, by_winner);
        assert_eq!(served, ["hi-flag"], "{}: the winner is back", case.name);
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{}", case.name);

        lock(&files.files).remove("one/a.yaml");
        lock(&files.files).remove("one/b.yaml");
        steps.pass().await;
        assert_eq!(
            registry.load().sets().count(),
            0,
            "{}: both gone",
            case.name
        );
    }
}

/// The cache directory saves what is served: after a restart two files of one name give the winner of a cold start,
/// also while the flag files cannot be read.
#[tokio::test]
async fn a_restart_with_two_files_of_one_name_keeps_the_winner() {
    let (winner_key, key) = (set_key(), loser_key());
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(&files, "one/b.yaml", &file_of_x(Some(&key), "lo.yaml"));
    look(&files, &cache, "").await;
    put(
        &files,
        "one/a.yaml",
        &file_of_x(Some(&winner_key), "hi.yaml"),
    );
    let cold = look(&files, &cache, "").await;
    assert_eq!(flags_behind(&cold.registry, Some(&winner_key)), ["hi-flag"]);
    lock(&files.down).push("hi.yaml");
    lock(&files.fails).insert("hi.yaml", || SourceError::failed("down"));
    let restored = look(&files, &cache, "").await;
    assert_eq!(
        flags_behind(&restored.registry, Some(&winner_key)),
        ["hi-flag"]
    );
    assert_eq!(flags_behind(&restored.registry, Some(&key)), NONE);
}

/// A restored flag set is of the file that it was saved from: a public file of the same name neither reads it, nor
/// drops it, nor empties its saved copy, and a keyed one does not take what was public.
#[tokio::test]
async fn a_restored_flag_set_stays_with_its_own_file_beside_another_of_its_name() {
    struct Case {
        name: &'static str,
        /// The file that was saved and the newcomer, and whether the saved one has the key.
        files: (&'static str, &'static str),
        keyed_saved: bool,
        /// Both files are there at the first run, not only the saved one.
        together: bool,
    }
    let case = |name, files, keyed_saved, together| Case {
        name,
        files,
        keyed_saved,
        together,
    };
    let cases = [
        case(
            "keyed saved, public beside it",
            ("one/a.yaml", "one/b.yaml"),
            true,
            true,
        ),
        case(
            "keyed saved, public added while down",
            ("one/a.yaml", "one/b.yaml"),
            true,
            false,
        ),
        case(
            "public saved, keyed added while down",
            ("one/a.yaml", "one/b.yaml"),
            false,
            false,
        ),
    ];
    let key = loser_key();
    for case in cases {
        let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
        put(&files, "lo.yaml", &flag_named("lo-flag"));
        put(&files, "hi.yaml", &flag_named("hi-flag"));
        let (saved, other) = case.files;
        let access = |keyed: bool| keyed.then_some(key.as_str());
        put(
            &files,
            saved,
            &file_of_x(access(case.keyed_saved), "hi.yaml"),
        );
        let newcomer = file_of_x(access(!case.keyed_saved), "lo.yaml");
        if case.together {
            put(&files, other, &newcomer);
        }
        look(&files, &cache, "").await;
        put(&files, other, &newcomer);
        lock(&files.fails).insert("hi.yaml", || SourceError::failed("down"));
        for restart in ["first", "second"] {
            let seen = look(&files, &cache, "").await;
            let got = (
                flags_behind(&seen.registry, Some(&key)),
                flags_behind(&seen.registry, None),
            );
            let want: (&[&str], &[&str]) = if case.keyed_saved {
                (&["hi-flag"], &[])
            } else {
                (&[], &["hi-flag"])
            };
            assert_eq!(got.0, want.0, "{}, {restart}: by key", case.name);
            assert_eq!(got.1, want.1, "{}, {restart}: no key", case.name);
            assert_eq!(seen.saved, ["x"], "{}, {restart}: the copy", case.name);
        }
    }
}

/// Invalid key settings of a file that lost its name revoke only what is its own: the public file that has the name
/// keeps serving while its flag file cannot be read.
#[tokio::test]
async fn revoking_a_file_that_lost_its_name_leaves_the_winner() {
    let key = loser_key();
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(
        &files,
        "seg/s.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u1]}\n",
    );
    let keyed = file_of_x(Some(&key), "lo.yaml") + "segments:\n  - key: seg/s.yaml\n";
    put(&files, "one/b.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &file_of_x(None, "hi.yaml"));
    steps.pass().await;
    assert_eq!(flags_behind(&registry, None), ["hi-flag"]);
    let invalid = "name: x\napiKeys: []\nflags:\n  - key: lo.yaml\n";
    put(&files, "one/b.yaml", invalid);
    put(&files, "hi.yaml", "hi-flag: [");
    for pass in ["first", "second"] {
        steps.pass().await;
        assert_eq!(flags_behind(&registry, None), ["hi-flag"], "{pass}");
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{pass}");
    }
}

/// A file that has lost its name, has its key settings revoked and is made public forgets the segments that were kept
/// of it: with its key back and its segments not listed, they do not serve.
#[tokio::test]
async fn a_losing_file_made_public_forgets_the_segments_kept_at_its_revocation() {
    let (winner_key, key) = (set_key(), loser_key());
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(
        &files,
        "seg/s.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u1]}\n",
    );
    let segments = "segments:\n  - key: seg/s.yaml\n";
    let keyed = file_of_x(Some(&key), "lo.yaml") + segments;
    put(&files, "one/b.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    assert_eq!(flags_behind(&registry, Some(&key)), ["lo-flag"]);
    put(
        &files,
        "one/a.yaml",
        &file_of_x(Some(&winner_key), "hi.yaml"),
    );
    steps.pass().await;
    let invalid = "name: x\napiKeys: []\nflags:\n  - key: lo.yaml\n";
    put(&files, "one/b.yaml", invalid);
    steps.pass().await;
    put(
        &files,
        "one/b.yaml",
        &(file_of_x(None, "lo.yaml") + segments),
    );
    steps.pass().await;
    lock(&files.down).push("seg/");
    put(&files, "one/b.yaml", &keyed);
    steps.pass().await;
    lock(&files.files).remove("one/a.yaml");
    for pass in ["first", "second"] {
        steps.pass().await;
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{pass}");
    }
}

const SECOND_KEY: &str = "c2Vjb25kLWtleQ==";
const THIRD_KEY: &str = "dGhpcmQta2V5";

fn key_of(encoded: &str) -> String {
    let key = String::from_utf8(BASE64.decode(encoded).unwrap_or_default()).unwrap_or_default();
    assert!(!key.is_empty(), "the key decodes");
    key
}

/// Three files of one name, in the order of their claims: the flag file and the flag of each, and its key.
const OF_X: [(&str, &str, &str, &str); 3] = [
    ("one/a.yaml", "hi.yaml", "hi-flag", LOSER_KEY),
    ("one/b.yaml", "lo.yaml", "lo-flag", SECOND_KEY),
    ("one/c.yaml", "mid.yaml", "mid-flag", THIRD_KEY),
];

/// A restart where the saved file cannot be read, beside other files of its name.
struct Unread {
    name: &'static str,
    /// The files at the first run: whether each is public. None: not there yet.
    first: [Option<bool>; 3],
    /// The same at the restart, for the files after the first.
    then: [Option<bool>; 2],
    /// How the first file stops to read.
    broken: fn(&Bucket),
    /// What cannot be read at the restart besides it.
    fails: &'static [&'static str],
    /// The flags behind the three keys and without a key after the restart.
    want: [&'static [&'static str]; 4],
}

fn not_read(files: &Bucket) {
    lock(&files.fails).insert("one/a.yaml", || SourceError::failed("down"));
}

fn not_parsed(files: &Bucket) {
    put(files, "one/a.yaml", "name: x\napiKeys: [");
}

fn seen_behind(registry: &Registry) -> [Vec<String>; 4] {
    let keys = OF_X.map(|(.., key)| key_of(key));
    let [a, b, c] = keys.each_ref().map(|key| flags_behind(registry, Some(key)));
    [a, b, c, flags_behind(registry, None)]
}

fn put_of_x(files: &Bucket, access: [Option<bool>; 3]) {
    for ((set_file, flags, _, key), public) in OF_X.into_iter().zip(access) {
        if let Some(public) = public {
            let key = key_of(key);
            put(
                files,
                set_file,
                &file_of_x((!public).then_some(key.as_str()), flags),
            );
        }
    }
}

/// What is restored of a file is its own: a file of the same name that cannot serve takes nothing of it, and the file
/// serves it again, under its key, once it is the only one left (semaphore `restoredVariants` and `touch`: last good
/// content is kept by flag set file).
#[tokio::test]
async fn a_restored_flag_set_that_cannot_be_read_is_never_claimed_by_another_file_of_its_name() {
    const NOTHING: [&[&str]; 4] = [&[], &[], &[], &[]];
    const KEYED: Option<bool> = Some(false);
    const PUBLIC: Option<bool> = Some(true);
    let both = |name, b, broken: fn(&Bucket)| Unread {
        name,
        first: [KEYED, b, None],
        then: [b, None],
        broken,
        fails: &["lo.yaml"],
        want: NOTHING,
    };
    let added = |name, b| Unread {
        first: [KEYED, None, None],
        ..both(name, b, not_read)
    };
    let three = |name, b, c| Unread {
        name,
        first: [KEYED, b, c],
        then: [b, c],
        broken: not_read,
        fails: &["lo.yaml", "mid.yaml"],
        want: NOTHING,
    };
    let cases = [
        both("keyed beside it", KEYED, not_read),
        both("keyed beside an unparsable one", KEYED, not_parsed),
        added("keyed added while down", KEYED),
        both("public beside it", PUBLIC, not_read),
        both("public beside an unparsable one", PUBLIC, not_parsed),
        added("public added while down", PUBLIC),
        three("three keyed", KEYED, KEYED),
        three("a public one of three", KEYED, PUBLIC),
        Unread {
            fails: &["absent.yaml"],
            want: [&[], &["lo-flag"], &[], &[]],
            ..both("a keyed one that reads", KEYED, not_read)
        },
        Unread {
            fails: &["absent.yaml"],
            want: [&[], &[], &[], &["lo-flag"]],
            ..both("a public one that reads", PUBLIC, not_read)
        },
    ];
    let mut wrong = Vec::new();
    for case in cases {
        let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
        for (_, flags, flag, _) in OF_X {
            put(&files, flags, &flag_named(flag));
        }
        put_of_x(&files, case.first);
        look(&files, &cache, "").await;
        let [b, c] = case.then;
        put_of_x(&files, [None, b, c]);
        (case.broken)(&files);
        for name in case.fails {
            lock(&files.fails).insert(name, || SourceError::failed("down"));
        }
        let relay = Restarted::start(&files, &cache).await;
        for round in ["first", "second"] {
            relay.rounds().await;
            let got = seen_behind(&relay.registry);
            if got != case.want {
                wrong.push(format!("{}, {round}: {got:?}", case.name));
            }
        }
        for (set_file, ..) in OF_X.into_iter().skip(1) {
            lock(&files.files).remove(set_file);
        }
        relay.rounds().await;
        relay.rounds().await;
        let got = seen_behind(&relay.registry);
        let alone: [&[&str]; 4] = [&["hi-flag"], &[], &[], &[]];
        if got != alone {
            wrong.push(format!("{}, alone: {got:?}", case.name));
        }
        relay.stopped().await;
        let saved = saved_of(&cache);
        if saved != [("one/a.yaml".to_owned(), vec!["hi.yaml".to_owned()])] {
            wrong.push(format!("{}, the copy: {saved:?}", case.name));
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// The saved flag sets: the flag set file of each, with the flag files saved for it.
fn saved_of(cache: &Cache) -> Vec<(String, Vec<String>)> {
    lock(&cache.0)
        .iter()
        .map(|record| {
            let file = OF_X
                .iter()
                .find(|(file, ..)| record.id == set_id(Some(("c", file))))
                .map_or_else(|| record.id.clone(), |(file, ..)| (*file).to_owned());
            let objects = record.objects.iter().map(|o| o.key.clone()).collect();
            (file, objects)
        })
        .collect()
}

/// One of two files of a name at a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtRestart {
    KeyedRead,
    KeyedUnread,
    KeyedGone,
    PublicRead,
    PublicUnread,
}

/// Every state of two files of one name, and of their flag files, across a restart: what a key, or no key, gets is only
/// of a file that has that key, or of a file that is public and was read as public.
#[tokio::test]
async fn no_state_of_two_files_of_one_name_gives_restored_content_to_another_key() {
    use AtRestart::{KeyedGone, KeyedRead, KeyedUnread, PublicRead, PublicUnread};
    let states = [KeyedRead, KeyedUnread, KeyedGone, PublicRead, PublicUnread]
        .into_iter()
        .flat_map(|state| [(state, true), (state, false)])
        .collect::<Vec<_>>();
    // which of the two files were there at the first run, so which one was saved
    let firsts = [[true, true], [true, false], [false, true]];
    let mut leaks = Vec::new();
    let mut rows = 0_usize;
    for first in firsts {
        for a in &states {
            for b in &states {
                rows = rows.saturating_add(1);
                leaks.extend(leaks_of(first, [*a, *b]).await);
            }
        }
    }
    assert_eq!((rows, leaks), (300, Vec::<String>::new()));
}

async fn leaks_of(first: [bool; 2], then: [(AtRestart, bool); 2]) -> Vec<String> {
    use AtRestart::{KeyedGone, KeyedUnread, PublicRead, PublicUnread};
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    let public = then.map(|(state, _)| matches!(state, PublicRead | PublicUnread));
    let access = |there: [bool; 2]| {
        let [a, b] = [0, 1]
            .map(|at: usize| (there.get(at) == Some(&true)).then(|| public.get(at) == Some(&true)));
        [a, b, None]
    };
    for (_, flags, flag, _) in OF_X {
        put(&files, flags, &flag_named(flag));
    }
    put_of_x(&files, access(first));
    look(&files, &cache, "").await;
    put_of_x(&files, access([true, true]));
    for ((set_file, flags, ..), (state, readable)) in OF_X.into_iter().zip(then) {
        if state == KeyedGone {
            lock(&files.files).remove(set_file);
        }
        if matches!(state, KeyedUnread | PublicUnread) {
            lock(&files.fails).insert(set_file, || SourceError::failed("down"));
        }
        if !readable {
            lock(&files.fails).insert(flags, || SourceError::failed("down"));
        }
    }
    let mut leaks = Vec::new();
    for restart in ["first", "second"] {
        // a file that nothing was saved for and that cannot be read leaves its place unread: passes are waited for
        let relay = Restarted::start(&files, &cache).await;
        let [a, b, _, none] = seen_behind(&relay.registry);
        relay.stopped().await;
        for (who, got) in [(Some(0), a), (Some(1), b), (None, none)] {
            let may: Vec<&str> = OF_X
                .iter()
                .zip(public)
                .enumerate()
                .filter(|(at, (_, public))| who.map_or(*public, |who| who == *at && !public))
                .map(|(_, ((_, _, flag, _), _))| *flag)
                .collect();
            if got.iter().any(|flag| !may.contains(&flag.as_str())) {
                leaks.push(format!(
                    "{first:?} {then:?} {restart}: {who:?} gets {got:?}"
                ));
            }
        }
        // a saved copy is of one file, with that file's keys and content
        for record in lock(&cache.0).iter() {
            let owned = OF_X
                .iter()
                .zip(public)
                .any(|((file, flags, _, key), public)| {
                    let keys = (!public).then(|| key_of(key));
                    record.id == set_id(Some(("c", file)))
                        && record.objects.iter().all(|o| o.key == *flags)
                        && record
                            .api_keys
                            .iter()
                            .map(ApiKey::expose)
                            .eq(keys.as_deref())
                });
            if !owned {
                leaks.push(format!("{first:?} {then:?} {restart}: a copy of another"));
            }
        }
    }
    leaks
}

/// semaphore `consumer.go`: a flag set file that is removed takes its last good content with it, also while another
/// file still names its flag set. Back with a flag file that cannot be read, it serves nothing of before.
#[tokio::test]
async fn a_removed_file_that_held_its_name_keeps_no_content() {
    let key = loser_key();
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(&files, "one/a.yaml", &file_of_x(Some(&key), "hi.yaml"));
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    let bad = format!("name: x\napiKeys: [{key}]\nflags:\n  - prefix: bad/\n");
    put(&files, "one/b.yaml", &bad);
    lock(&files.down).push("bad/");
    steps.pass().await;
    assert_eq!(flags_behind(&registry, Some(&key)), ["hi-flag"]);
    lock(&files.files).remove("one/a.yaml");
    steps.pass().await;
    assert_eq!(flags_behind(&registry, Some(&key)), NONE);
    lock(&files.fails).insert("hi.yaml", || SourceError::failed("down"));
    put(&files, "one/a.yaml", &file_of_x(Some(&key), "hi.yaml"));
    lock(&files.files).remove("one/b.yaml");
    for pass in ["first", "second"] {
        steps.pass().await;
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{pass}");
    }
}

/// A flag file that the set of another file reads too stays cached when a flag set file is removed: it is not read
/// again. The listing marker does not follow the new content, so only a second read could show it.
#[tokio::test]
async fn a_removed_file_keeps_cached_what_another_flag_set_reads() {
    let key = loser_key();
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    lock(&files.markers).insert("hi.yaml", "v1");
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(&files, "one/a.yaml", &file_of_x(Some(&key), "hi.yaml"));
    let other = "name: y\npublic: true\nflags:\n  - key: hi.yaml\n";
    put(&files, "one/b.yaml", other);
    // a second file of `x`: the name stays when the first file goes
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "one/c.yaml", &file_of_x(Some(&key), "lo.yaml"));
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.files).remove("one/a.yaml");
    steps.pass().await;
    put(&files, "hi.yaml", &flag_named("new-flag"));
    // the other set is built again, with one file more
    put(&files, "more.yaml", &flag_named("more-flag"));
    put(
        &files,
        "one/b.yaml",
        &format!("{other}  - key: more.yaml\n"),
    );
    steps.pass().await;
    assert_eq!(flags_behind(&registry, None), ["hi-flag", "more-flag"]);
}
