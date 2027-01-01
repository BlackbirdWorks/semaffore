//! Keys and public access of a restored flag set.

use super::{
    Break, Bucket, FLAG, KEY_AAA, KEY_BBB, Ordering, PANICS, SourceError, as_it_is, capture_logs,
    down, look, not_listed, put, refused, run, saved_keys, seen, source, strings,
};
use rstest::rstest;
use semaffore_testhelpers::word_of;

const KEYED: &str = "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n";
const OPEN: &str = "public: true\nflags:\n  - key: f.yaml\n";
const NEW: &str = "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n";
const GONE: &str = "apiKeys: [set-new]\nflags:\n  - key: gone.yaml\n";
const NEW_KEY: &[&str] = &["set-new"];
const SET_A: &[&str] = &["set-a"];
const NONE: &[&str] = &[];

fn removed(files: &Bucket) {
    files.files.lock().remove("one/a.yaml");
}

fn unkeyed(files: &Bucket) {
    put(files, "one/a.yaml", "flags:\n  - key: f.yaml\n");
}

fn no_pass_ends(files: &Bucket) {
    files.down.lock().push(PANICS);
}

fn a_pass_reads_nothing(files: &Bucket) {
    files.down.lock().push("one/");
    files.fails.lock().insert("d/g.yaml", down);
}

fn broken_flags(files: &Bucket) {
    put(files, "f.yaml", "f: [");
}

fn denied_flags(files: &Bucket) {
    files.fails.lock().insert("f.yaml", || SourceError::Denied);
}

fn throttled_flags(files: &Bucket) {
    files
        .fails
        .lock()
        .insert("f.yaml", || SourceError::Throttled);
}

fn second_apart(files: &Bucket) {
    files.apart.store(true, Ordering::Relaxed);
}

/// Across a restart the saved copy of a flag set file says who reaches it until the file is read again: one saved under
/// keys is not served without a key, one saved as public is.
#[rstest]
#[case::keyed_to_public(KEYED, OPEN)]
#[case::public_to_keyed(OPEN, KEYED)]
#[tokio::test]
async fn a_flag_set_file_turned_public_or_keyed_is_restored_as_it_was_saved(
    #[case] before: &str,
    #[case] after: &str,
) {
    let (files, cache) = source(false);
    // whether the key and no key reach the flag set
    let reached = async || {
        let snapshot = look(&files, &cache, "").await.registry.load();
        (
            snapshot.resolve("set-a").is_some(),
            snapshot.public().is_some(),
        )
    };
    let of = |text: &str| (text == KEYED, text == OPEN);
    put(&files, "one/a.yaml", before);
    assert_eq!(reached().await, of(before), "saved");
    put(&files, "one/a.yaml", after);
    files.down.lock().push("one/");
    assert_eq!(reached().await, of(before), "restored");
    files.down.lock().clear();
    assert_eq!(reached().await, of(after), "read");
    files.down.lock().push("one/");
    assert_eq!(reached().await, of(after), "restored again");
}

/// semaphore `notePublic`: a public flag set is named once however it came to be served, also one of the saved copy
/// that the first pass takes away, and not again by a pass that changes nothing.
#[rstest]
#[case::the_first_pass_removes_the_set(removed)]
#[case::the_first_pass_refuses_the_file(unkeyed)]
#[case::nothing_changed(as_it_is)]
#[case::the_source_cannot_be_listed(not_listed)]
#[tokio::test]
async fn a_restored_public_flag_set_is_named_once(#[case] break_it: Break) {
    let (files, cache) = source(false);
    put(&files, "one/a.yaml", OPEN);
    run(&files, &cache, "").await;
    break_it(&files);
    let logs = capture_logs();
    look(&files, &cache, "").await;
    let told = logs.lines_with("flag set is served without an API key (public)");
    assert_eq!(told, 1, "{}", logs.text());
}

/// A saved flag set `default` that had API keys is not restored once the `flags` block has none: the first pass alone
/// may serve it without a key. One that was public and still is comes back as before.
#[rstest]
#[case::every_key_removed(&[KEY_AAA], &[], &["a:1"], false)]
#[case::public_before_and_now(&[], &[], &["a:1", "default:1"], true)]
#[case::keys_kept(&[KEY_AAA], &[KEY_AAA], &["a:1", "default:1"], false)]
#[tokio::test]
async fn a_restored_default_flag_set_is_public_only_if_it_was_saved_public(
    #[case] saved: &[&str],
    #[case] now: &[&str],
    #[case] served: &[&str],
    #[case] public: bool,
    // no pass of any place ends, or each ends and reads nothing of the block
    #[values(no_pass_ends, a_pass_reads_nothing)] take_down: Break,
) {
    let keys = |of: &[&str]| of.iter().map(|&key| word_of(key)).collect::<Vec<_>>();
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    *files.default_keys.lock() = keys(saved);
    run(&files, &cache, "d/g.yaml").await;

    *files.default_keys.lock() = keys(now);
    take_down(&files);
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "d/g.yaml").await;
        let got = looked.registry.load().public().is_some();
        assert_eq!((looked.served, got), (strings(served), public), "{restart}");
    }
}

/// A copy that the `flags` block refuses for its sources stays on disk until a pass serves `default`: reverting the
/// edit, or the binary, while the store is down finds it again. A public copy stays public.
#[rstest]
#[case::a_keyed_copy(&[KEY_AAA], &[KEY_AAA], &[KEY_AAA])]
#[case::a_public_copy_after_the_block_got_keys(&[], &[KEY_AAA], &[])]
#[tokio::test]
async fn a_copy_refused_for_its_definition_stays_until_a_pass_serves_default(
    #[case] saved: &[&str],
    #[case] edited: &[&str],
    #[case] reverted: &[&str],
) {
    let keys = |of: &[&str]| of.iter().map(|&key| word_of(key)).collect::<Vec<_>>();
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    *files.default_keys.lock() = keys(saved);
    run(&files, &cache, "d/g.yaml").await;

    files.down.lock().push("one/");
    for name in ["d/g.yaml", "d/typo.yaml"] {
        files.fails.lock().insert(name, down);
    }
    *files.default_keys.lock() = keys(edited);
    let typo = look(&files, &cache, "d/typo.yaml").await;
    assert_eq!(
        (typo.served, typo.saved),
        (strings(&["a:1"]), strings(&["a", "default"])),
        "mistyped"
    );
    *files.default_keys.lock() = keys(reverted);
    let found = look(&files, &cache, "d/g.yaml").await;
    assert_eq!(found.served, ["a:1", "default:1"], "reverted");
    let public = found.registry.load().public().is_some();
    assert_eq!(public, reverted.is_empty(), "reverted: public");
}

/// New content that is too large for the cache directory cannot replace the copy: a copy that holds a removed key
/// goes rather than stays.
#[rstest]
#[tokio::test]
async fn a_removed_key_does_not_stay_in_a_copy_that_cannot_be_replaced() {
    let (files, cache) = source(false);
    run(&files, &cache, "").await;
    assert_eq!(saved_keys(&cache), ["set-a"], "the first copy");

    cache.3.store(FLAG.len(), Ordering::Relaxed);
    files.files.lock().insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    files
        .files
        .lock()
        .insert("f.yaml".to_owned(), format!("{FLAG}# over the limit\n"));
    let looked = look(&files, &cache, "").await;
    assert_eq!(seen(&looked).1, ["set-new"], "live");
    assert_eq!(saved_keys(&cache), Vec::<String>::new(), "the copy");
}

/// A save that failed can leave a copy from before a key was removed. A restart serves it until the flag set file is
/// read and parses: that read refuses a key that is gone from it, whatever else cannot be read. `want` is the keys
/// served at that start, the keys saved by it and the keys served once the flag set files cannot be listed.
#[rstest]
#[case::all_else_reads(Some(NEW), as_it_is, [NEW_KEY, NEW_KEY, NEW_KEY])]
#[case::the_flag_file_does_not_parse(Some(NEW), broken_flags, [NEW_KEY, NEW_KEY, NEW_KEY])]
#[case::the_flag_file_is_refused_by_the_store(Some(NEW), denied_flags, [NEW_KEY, NEW_KEY, NEW_KEY])]
#[case::the_request_limit_cuts_the_flag_file(Some(NEW), throttled_flags, [NEW_KEY, NEW_KEY, NEW_KEY])]
#[case::a_second_connection_is_never_read(Some(NEW), second_apart, [NEW_KEY, NEW_KEY, NEW_KEY])]
#[case::the_set_file_names_a_missing_file(Some(GONE), as_it_is, [NEW_KEY, NEW_KEY, NEW_KEY])]
#[case::the_set_file_does_not_parse(Some("apiKeys: ["), as_it_is, [SET_A, SET_A, SET_A])]
#[case::the_store_refuses_the_set_file(Some(NEW), refused, [SET_A, SET_A, SET_A])]
#[case::the_set_file_is_gone(None, as_it_is, [NONE, NONE, NONE])]
#[tokio::test]
async fn a_rotated_key_does_not_come_back_from_the_copy(
    #[case] now: Option<&str>,
    #[case] break_it: Break,
    #[case] want: [&[&str]; 3],
) {
    let (files, cache) = source(false);
    run(&files, &cache, "").await;
    assert_eq!(saved_keys(&cache), ["set-a"], "the copy");
    files.files.lock().remove("one/a.yaml");
    if let Some(text) = now {
        put(&files, "one/a.yaml", text);
    }
    break_it(&files);
    let live = seen(&look(&files, &cache, "").await).1;
    let saved = saved_keys(&cache);
    files.down.lock().push("one/");
    let restored = seen(&look(&files, &cache, "").await).1;
    assert_eq!([live, saved, restored], want.map(strings));
}

#[rstest]
#[tokio::test]
async fn a_rotated_key_of_the_bootstrap_file_does_not_come_back_before_the_first_pass() {
    let new = word_of(KEY_BBB);
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    *files.default_keys.lock() = vec![word_of(KEY_AAA)];
    run(&files, &cache, "d/g.yaml").await;

    *files.default_keys.lock() = vec![new.clone()];
    // no pass of any place ends, so what answers is what was restored
    files.down.lock().push(PANICS);
    let mut want = vec![new, "set-a".to_owned()];
    want.sort();
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "d/g.yaml").await;
        assert_eq!(seen(&looked).1, want, "{restart}: served");
        assert_eq!(saved_keys(&cache), want, "{restart}: saved");
    }
}

#[rstest]
#[tokio::test]
async fn the_content_checksum_takes_nothing_from_the_api_keys() {
    let checksum = async |keys: &[&str]| {
        let (files, cache) = source(false);
        put(&files, "d/g.yaml", FLAG);
        *files.default_keys.lock() = keys.iter().map(|&key| word_of(key)).collect();
        look(&files, &cache, "d/g.yaml").await.checksum
    };
    assert_eq!(
        checksum(&[KEY_AAA]).await,
        checksum(&[KEY_AAA, KEY_BBB]).await
    );
}

/// `entry` is the source of the `flags` block before and after the restart, `named` the flag file of the flag set file
/// after it.
#[rstest]
#[case::the_source_of_the_flags_block_changes(
    ("d/a.yaml", "d/b.yaml"), "f.yaml", &["d/b.yaml", "f.yaml"]
)]
#[case::the_flag_set_file_names_another_flag_file(
    ("d/a.yaml", "d/a.yaml"), "h.yaml", &["d/a.yaml", "h.yaml"]
)]
#[tokio::test]
async fn info_lists_no_restored_file_that_the_flag_set_no_longer_names(
    #[case] entry: (&str, &str),
    #[case] named: &str,
    #[case] want: &[&str],
) {
    let (files, cache) = source(false);
    put(&files, "d/a.yaml", &FLAG.replace("f:", "a:"));
    put(&files, "d/b.yaml", &FLAG.replace("f:", "b:"));
    put(&files, "h.yaml", FLAG);
    run(&files, &cache, entry.0).await;
    let set = format!("apiKeys: [set-a]\nflags:\n  - key: {named}\n");
    put(&files, "one/a.yaml", &set);
    let looked = look(&files, &cache, entry.1).await;
    let flags: Vec<String> = seen(&looked)
        .2
        .into_iter()
        .filter(|key| !key.starts_with("flagsets/"))
        .collect();
    assert_eq!(flags, want);
}
