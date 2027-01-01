//! `cacheDir` through the real binary: what is served is saved and served again while the source cannot be listed; a
//! damaged or unusable directory never stops the start. The source is made unlistable by its mode, as for semaphore.

#![cfg(test)]

use semaffore_testhelpers::word_of;
use std::borrow::Cow;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use rstest::rstest;
use semaffore_testhelpers::{free_port, signal_target, test_timeout};

fn flag(value: u8) -> String {
    format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n")
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A source directory, a cache directory and the bootstrap file of one relay.
struct Site {
    dir: tempfile::TempDir,
    /// The prefixes of `flagSets.sources`.
    prefixes: &'static [&'static str],
    /// More of the bootstrap file.
    more: Cow<'static, str>,
    /// Add a second connection, at `apart/`.
    apart: bool,
}

impl Site {
    fn new() -> Self {
        let site = Self {
            dir: tempfile::tempdir().unwrap(),
            prefixes: &["flagsets/"],
            more: Cow::Borrowed(""),
            apart: false,
        };
        std::fs::create_dir(site.path("flagsets")).unwrap();
        std::fs::write(
            site.path("flagsets/s.yaml"),
            "public: true\nflags:\n  - key: f.yaml\n",
        )
        .unwrap();
        std::fs::write(site.path("f.yaml"), flag(1)).unwrap();
        site
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn start(&self) -> Relay {
        let port = free_port();
        let mut sources = self
            .prefixes
            .iter()
            .map(|prefix| format!("    - {{connection: control, prefix: {prefix}}}\n"))
            .collect::<Vec<_>>()
            .concat();
        let mut apart = String::new();
        if self.apart {
            let root = self.path("apart");
            apart = format!("  apart: {{type: file, path: {}}}\n", root.display());
            sources.push_str("    - {connection: apart, prefix: flagsets/}\n");
        }
        let more = &self.more;
        let text = include_str!("fixtures/cache_01.txt")
            .replace("@root@", &self.dir.path().display().to_string())
            .replace("@apart@", &apart)
            .replace("@sources@", &sources)
            .replace("@more@", more)
            .replace("@port@", &port.to_string());
        std::fs::write(self.path("bootstrap.yaml"), text).unwrap();
        let log = std::fs::File::create(self.path("relay.log")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env_remove("SEMAPHORE_CACHE_DIR")
            .env("SEMAPHORE_CONFIG", self.path("bootstrap.yaml"))
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        Relay { child, port }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.path("relay.log")).unwrap_or_default()
    }

    fn snapshot(&self) -> String {
        std::fs::read_to_string(self.path("cache/snapshot.json")).unwrap_or_default()
    }

    fn objects(&self) -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = std::fs::read_dir(self.path("cache/objects"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        found.sort();
        found
    }
}

struct Relay {
    child: Child,
    port: u16,
}

impl Relay {
    fn request(&self, head: &str, body: &str) -> Option<String> {
        self.request_with(head, "", body)
    }

    fn request_with(&self, head: &str, header: &str, body: &str) -> Option<String> {
        // guarded, so that a relay that holds the connection fails the test and does not hang it
        let address = SocketAddr::from(([127, 0, 0, 1], self.port));
        let guard = test_timeout();
        let mut stream = TcpStream::connect_timeout(&address, guard).ok()?;
        stream.set_read_timeout(Some(guard)).ok()?;
        stream.set_write_timeout(Some(guard)).ok()?;
        let length = body.len();
        write!(
            stream,
            "{head} HTTP/1.1{header}\r\nhost: relay\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n{body}"
        )
        .ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).ok()?;
        Some(answer)
    }

    /// Wait until `/readyz` answers with `text` in it.
    fn readyz_says(&self, text: &str) -> bool {
        until(|| {
            self.request("GET /readyz", "")
                .is_some_and(|a| a.contains(text))
        })
    }

    fn value(&self) -> String {
        self.value_of("")
    }

    /// The answer to the flag `f` asked with `key`, with none when it is empty.
    fn value_of(&self, key: &str) -> String {
        let header = if key.is_empty() {
            String::new()
        } else {
            format!("\r\nauthorization: Bearer {key}")
        };
        self.request_with(
            "POST /ofrep/v1/evaluate/flags/f",
            &header,
            "{\"context\":{\"targetingKey\":\"u\"}}",
        )
        .unwrap_or_default()
    }

    /// Stop with SIGTERM and wait for the exit.
    fn stop(mut self) {
        let target = signal_target(self.child.id()).expect("no thread of the relay waits");
        let status = Command::new("kill")
            .arg(target.to_string())
            .status()
            .unwrap();
        assert!(status.success(), "kill");
        self.child.wait().unwrap();
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn until(mut done: impl FnMut() -> bool) -> bool {
    let began = Instant::now();
    let guard = test_timeout();
    while began.elapsed() < guard {
        if done() {
            return true;
        }
        // synchronous guarded poll for external child-process OS state (/readyz, exit, snapshot/log files)
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

/// A first run that leaves a saved state behind: it is written by the time the relay is gone.
fn saved() -> Site {
    let site = Site::new();
    let relay = site.start();
    assert!(relay.readyz_says("serving"), "{}", site.log());
    relay.stop();
    assert!(!site.snapshot().is_empty(), "{}", site.log());
    site
}

#[rstest]
fn the_saved_copy_is_served_while_the_source_is_down_and_the_source_wins_when_back() {
    if modes_are_not_enforced() {
        return;
    }
    let site = saved();
    let before = site.snapshot();
    for (path, want) in [
        ("cache", 0o700),
        ("cache/objects", 0o700),
        ("cache/snapshot.json", 0o600),
    ] {
        let got = std::fs::metadata(site.path(path))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(got & 0o777, want, "{path}");
    }

    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    let degraded = relay.readyz_says("degraded");
    let value = relay.value();
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    assert!(degraded, "{}", site.log());
    assert!(value.contains("\"value\":1"), "{value}");
    assert_eq!(site.snapshot(), before, "nothing changed, nothing written");

    std::fs::write(site.path("f.yaml"), flag(2)).unwrap();
    let relay = site.start();
    assert!(
        until(|| relay.value().contains("\"value\":2")),
        "{}",
        site.log()
    );
    relay.stop();
    assert_ne!(site.snapshot(), before);
    assert_eq!(site.objects().len(), 2, "the old objects are removed");
}

fn truncate_to_garbage(site: &Site) {
    std::fs::write(&site.objects()[0], "x").unwrap();
}

fn remove_an_object(site: &Site) {
    std::fs::remove_file(&site.objects()[0]).unwrap();
}

fn flip_a_bit(site: &Site) {
    let path = &site.objects()[0];
    let mut body = std::fs::read(path).unwrap();
    body[0] ^= 1;
    std::fs::write(path, body).unwrap();
}

fn garbage_snapshot(site: &Site) {
    std::fs::write(site.path("cache/snapshot.json"), "garbage").unwrap();
}

fn other_layout(site: &Site) {
    std::fs::write(site.path("cache/VERSION"), "other 9\n").unwrap();
}

#[rstest]
#[case::corrupt_snapshot(garbage_snapshot, "is corrupt, starting empty")]
#[case::missing_object(remove_an_object, "objects discarded")]
#[case::a_flag_set_that_cannot_be_built_from_what_is_left(
    remove_an_object,
    "cannot be built, starting empty"
)]
#[case::truncated_object(truncate_to_garbage, "objects discarded")]
#[case::wrong_checksum(flip_a_bit, "objects discarded")]
#[case::another_layout_version(other_layout, "cache directory refused")]
fn a_damaged_copy_is_not_served(#[case] damage: fn(&Site), #[case] want_log: &str) {
    if modes_are_not_enforced() {
        return;
    }
    let site = saved();
    damage(&site);
    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    let unready = relay.readyz_says("flag-source-unread");
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    assert!(unready, "{}", site.log());
    assert!(site.log().contains(want_log), "{}", site.log());
}

fn a_file(site: &Site) {
    std::fs::write(site.path("cache"), "x").unwrap();
}

fn foreign_files(site: &Site) {
    std::fs::create_dir(site.path("cache")).unwrap();
    std::fs::write(site.path("cache/mine"), "x").unwrap();
}

fn read_only(site: &Site) {
    std::fs::create_dir(site.path("cache")).unwrap();
    mode(&site.path("cache"), 0o500);
}

#[rstest]
#[case::a_file(a_file, false)]
#[case::foreign_files(foreign_files, false)]
// a process that bypasses directory modes can write a read only directory
#[case::read_only(read_only, true)]
fn a_directory_that_cannot_be_used_does_not_stop_the_start(
    #[case] prepare: fn(&Site),
    #[case] needs_modes: bool,
) {
    if needs_modes && modes_are_not_enforced() {
        return;
    }
    let site = Site::new();
    prepare(&site);
    let relay = site.start();
    let serving = relay.readyz_says("serving");
    let logged = until(|| site.log().contains("cache directory refused"));
    relay.stop();
    if site.path("cache").is_dir() {
        mode(&site.path("cache"), 0o700);
    }
    assert!(serving && logged, "{}", site.log());
}

const CACHE_GO_FILES: &[(&str, &[u8])] = &[
    ("VERSION", include_bytes!("fixtures/cache-go/VERSION")),
    (
        "snapshot.json",
        include_bytes!("fixtures/cache-go/snapshot.json"),
    ),
    (
        "objects/a673a4ad5521e29dcc3db64d035193d61a656a3e7f263131305fc91d4ee075ac",
        include_bytes!(
            "fixtures/cache-go/objects/a673a4ad5521e29dcc3db64d035193d61a656a3e7f263131305fc91d4ee075ac"
        ),
    ),
    (
        "objects/f8184f379a9740a6733b7662d40a626ff2ec17e1207ae3654939424543540033",
        include_bytes!(
            "fixtures/cache-go/objects/f8184f379a9740a6733b7662d40a626ff2ec17e1207ae3654939424543540033"
        ),
    ),
];

/// The fixture is a directory that semaphore wrote: its format is the one this relay wrote before the records said
/// where their content was read from. It is another program's data: not served, and not written to.
#[rstest]
fn a_copy_in_the_older_format_is_left_as_it_is_with_one_line() {
    if modes_are_not_enforced() {
        return;
    }
    let site = Site::new();
    std::fs::create_dir_all(site.path("cache/objects")).unwrap();
    for (name, bytes) in CACHE_GO_FILES {
        std::fs::write(site.path(&format!("cache/{name}")), bytes).unwrap();
    }
    let files = || {
        let mut all = vec![site.path("cache/VERSION"), site.path("cache/snapshot.json")];
        all.extend(site.objects());
        all.into_iter()
            .map(|path| (std::fs::read(&path).unwrap(), path))
            .collect::<Vec<_>>()
    };
    let theirs = files();
    // while the store is down, then while it answers: a relay that reads would save at its stop
    for (down, readiness) in [(true, "flag-source-unread"), (false, "200 OK")] {
        mode(&site.path("flagsets"), if down { 0o000 } else { 0o700 });
        let relay = site.start();
        let told = relay.readyz_says(readiness);
        let value = relay.value();
        relay.stop();
        assert!(told, "down {down}: {}", site.log());
        assert_eq!(value.contains("\"value\":1"), !down, "down {down}: {value}");
        let log = site.log();
        let lines: Vec<_> = log
            .lines()
            .filter(|line| line.contains("older format"))
            .collect();
        let dir = site.path("cache").display().to_string();
        assert!(
            matches!(lines[..], [line] if line.contains("WARN") && line.contains(&dir)),
            "down {down}: {log}"
        );
        assert_eq!(files(), theirs, "down {down}");
    }
}

#[rstest]
fn a_copy_is_given_back_to_the_source_it_was_read_from_only() {
    if modes_are_not_enforced() {
        return;
    }
    let mut site = saved();
    std::fs::create_dir(site.path("other")).unwrap();
    mode(&site.path("other"), 0o000);
    mode(&site.path("flagsets"), 0o000);
    site.prefixes = &["other/"];
    let relay = site.start();
    let unread = relay.readyz_says("flag-source-unread");
    let value = relay.value();
    relay.stop();
    assert!(unread, "{}", site.log());
    assert!(!value.contains("\"value\":1"), "{value}");

    // and it left the directory: the old source does not find it again
    site.prefixes = &["flagsets/"];
    let relay = site.start();
    let unread = relay.readyz_says("flag-source-unread");
    let value = relay.value();
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    mode(&site.path("other"), 0o700);
    assert!(unread, "{}", site.log());
    assert!(!value.contains("\"value\":1"), "{value}");
}

/// The prefix is widened before a restart during an outage: it covers the one the copy was read under, so the copy is
/// restored, as a reload keeps the flag set.
#[rstest]
fn a_copy_is_restored_under_a_prefix_that_covers_the_one_it_was_read_under() {
    if modes_are_not_enforced() {
        return;
    }
    let mut site = saved();
    mode(&site.path("flagsets"), 0o000);
    site.prefixes = &["\"\""];
    let relay = site.start();
    let degraded = relay.readyz_says("degraded");
    let value = relay.value();
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    assert!(degraded, "{}", site.log());
    assert!(value.contains("\"value\":1"), "{value}\n{}", site.log());
}

/// The words of the test keys: the first key of the flag set `a`, its next key and the key of `b`. The first two
/// built (`key_of`) are those the directories of `cache-go-sets` were recorded with.
const OLD_KEY: &str = "key aaa";
const NEW_KEY: &str = "key bbb";
const OTHER_KEY: &str = "caller ccc";

#[rstest]
fn a_public_copy_of_the_flags_block_is_not_served_once_the_block_has_keys() {
    if modes_are_not_enforced() {
        return;
    }
    let key = word_of(OLD_KEY);
    let keyed = format!(
        "flags:\n  apiKeys: [{key}]\n  sources:\n    - {{connection: control, key: d/g.yaml}}\n"
    );
    let public = "flags:\n  sources:\n    - {connection: control, key: d/g.yaml}\n";
    let mut site = Site::new();
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    std::fs::create_dir(site.path("d")).unwrap();
    std::fs::write(site.path("d/g.yaml"), flag(5)).unwrap();
    site.more = public.into();
    let relay = site.start();
    assert!(relay.readyz_says("serving"), "{}", site.log());
    relay.stop();

    mode(&site.path("d/g.yaml"), 0o000);
    for (name, more, asked, want) in [
        ("under a keyed block", keyed.as_str(), key.as_str(), false),
        ("under the public block again", public, "", true),
    ] {
        site.more = more.to_owned().into();
        let relay = site.start();
        let degraded = relay.readyz_says("degraded");
        let value = relay.value_of(asked);
        relay.stop();
        assert!(degraded, "{name}: {}", site.log());
        assert_eq!(
            value.contains("\"value\":5"),
            want,
            "{name}: {value}\n{}",
            site.log()
        );
    }
}

/// A flag set file in `dir` that only the built key opens.
fn keyed_set(site: &Site, path: &str) -> String {
    let key = word_of(OLD_KEY);
    std::fs::write(
        site.path(path),
        format!("apiKeys: [{key}]\nflags:\n  - key: f.yaml\n"),
    )
    .unwrap();
    key
}

/// Run until `/readyz` says `state`, ask once with `key` and stop.
fn ask(site: &Site, state: &str, key: &str) -> String {
    let relay = site.start();
    assert!(relay.readyz_says(state), "{state}: {}", site.log());
    let answer = relay.value_of(key);
    relay.stop();
    answer
}

#[rstest]
fn a_key_of_a_removed_flag_set_does_not_come_back_from_the_copy() {
    if modes_are_not_enforced() {
        return;
    }
    let site = Site::new();
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    let key = keyed_set(&site, "flagsets/a.yaml");
    let answer = ask(&site, "serving", &key);
    assert!(answer.contains("\"value\":1"), "{answer}");

    std::fs::remove_file(site.path("flagsets/a.yaml")).unwrap();
    let answer = ask(&site, "empty", &key);
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");

    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    // a readiness of a pass comes after the restore; before it every key gets 401
    let unread = relay.readyz_says("flag-source-unread");
    let answer = relay.value_of(&key);
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    assert!(unread, "{}", site.log());
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
}

#[rstest]
fn a_change_of_only_an_api_key_is_saved_and_restored() {
    if modes_are_not_enforced() {
        return;
    }
    let [old, new] = [OLD_KEY, NEW_KEY].map(word_of);
    let site = Site::new();
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    write_set(&site, "flagsets/a.yaml", &old);
    let answer = ask(&site, "serving", &old);
    assert!(answer.contains("\"value\":1"), "{answer}");
    write_set(&site, "flagsets/a.yaml", &new);
    let answer = ask(&site, "serving", &new);
    assert!(answer.contains("\"value\":1"), "{answer}");

    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    let degraded = relay.readyz_says("degraded");
    let answers = [relay.value_of(&new), relay.value_of(&old)];
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    assert!(degraded, "{}", site.log());
    assert!(answers[0].contains("\"value\":1"), "{}", answers[0]);
    assert!(answers[1].starts_with("HTTP/1.1 401"), "{}", answers[1]);
}

/// A flag set file with the API key list `keys` (empty: a public set).
fn write_set(site: &Site, path: &str, keys: &str) {
    let line = if keys.is_empty() {
        "public: true\n".to_owned()
    } else {
        format!("apiKeys: [{keys}]\n")
    };
    std::fs::write(site.path(path), format!("{line}flags:\n  - key: f.yaml\n")).unwrap();
}

fn remove_the_set(site: &Site) {
    std::fs::remove_file(site.path("flagsets/a.yaml")).unwrap();
}

fn rename_and_rotate(site: &Site) {
    remove_the_set(site);
    write_set(site, "flagsets/c.yaml", &word_of(NEW_KEY));
}

fn invalid_keys(site: &Site) {
    write_set(site, "flagsets/a.yaml", "\"\"");
}

fn lose_the_claim(site: &Site) {
    write_set(site, "flagsets/b.yaml", &word_of(OLD_KEY));
}

fn rotate(site: &Site) {
    write_set(site, "flagsets/a.yaml", &word_of(NEW_KEY));
}

/// `before` is the key of the flag set `a` at first, none for a public set. `live` answers after the change and after
/// the restart; `refused` is refused both times (none: a request without a key).
#[rstest]
#[case::the_set_is_removed(Some(OLD_KEY), remove_the_set, OTHER_KEY, Some(OLD_KEY))]
#[case::the_set_is_renamed_and_its_key_rotated(
    Some(OLD_KEY),
    rename_and_rotate,
    OTHER_KEY,
    Some(OLD_KEY)
)]
#[case::the_new_keys_are_not_valid(Some(OLD_KEY), invalid_keys, OTHER_KEY, Some(OLD_KEY))]
#[case::a_set_loses_its_claim(Some(OLD_KEY), lose_the_claim, OLD_KEY, Some(OTHER_KEY))]
#[case::the_key_is_rotated(Some(OLD_KEY), rotate, NEW_KEY, Some(OLD_KEY))]
#[case::a_public_set_gets_a_key(None, rotate, NEW_KEY, None)]
fn a_key_the_relay_refuses_is_not_restored_while_another_connection_was_never_read(
    #[case] before: Option<&str>,
    #[case] change: fn(&Site),
    #[case] live: &str,
    #[case] refused: Option<&str>,
) {
    if modes_are_not_enforced() {
        return;
    }
    let mut site = Site::new();
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    write_set(
        &site,
        "flagsets/a.yaml",
        &before.map_or_else(String::new, word_of),
    );
    write_set(&site, "flagsets/b.yaml", &word_of(OTHER_KEY));
    let live = word_of(live);
    let refused = refused.map_or_else(String::new, word_of);

    let relay = site.start();
    assert!(relay.readyz_says("serving"), "{}", site.log());
    relay.stop();

    site.apart = true;
    std::fs::create_dir_all(site.path("apart/flagsets")).unwrap();
    mode(&site.path("apart/flagsets"), 0o000);
    change(&site);
    let relay = site.start();
    // the live key first: until the restored state is published every key gets 401, so only a 401 after a 200
    // is the refusal of this run, and only then is it in the copy the stop leaves
    let changed = until(|| {
        relay.value_of(&live).starts_with("HTTP/1.1 200")
            && relay.value_of(&refused).starts_with("HTTP/1.1 401")
    });
    let unread = relay.readyz_says("flag-source-unread");
    relay.stop();
    assert!(changed && unread, "{}", site.log());

    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    // the restored state is served once the live key answers
    let restored = until(|| relay.value_of(&live).starts_with("HTTP/1.1 200"));
    let answer = relay.value_of(&refused);
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    mode(&site.path("apart/flagsets"), 0o700);
    assert!(restored, "{}", site.log());
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
}

#[rstest]
fn the_flag_set_of_a_second_source_of_a_connection_is_kept_while_it_is_down() {
    if modes_are_not_enforced() {
        return;
    }
    let mut site = Site::new();
    site.prefixes = &["flagsets/", "two/"];
    std::fs::create_dir(site.path("two")).unwrap();
    let key = keyed_set(&site, "two/b.yaml");
    let answer = ask(&site, "serving", &key);
    assert!(answer.contains("\"value\":1"), "{answer}");

    mode(&site.path("two"), 0o000);
    let first = ask(&site, "degraded", &key);
    let second = ask(&site, "degraded", &key);
    mode(&site.path("two"), 0o700);
    for answer in [first, second] {
        assert!(answer.contains("\"value\":1"), "{answer}\n{}", site.log());
    }
}

const KEY_ENTRY: &str = "flags:\n  sources:\n    - {connection: control, key: d/g.yaml}\n";
const PREFIX_ENTRY: &str = "flags:\n  sources:\n    - {connection: control, prefix: d/}\n";

fn hide_the_file(site: &Site) {
    mode(&site.path("d/g.yaml"), 0o000);
}

fn show_the_file(site: &Site) {
    mode(&site.path("d/g.yaml"), 0o600);
}

fn break_the_file(site: &Site) {
    std::fs::write(site.path("d/g.yaml"), "f: [").unwrap();
}

fn remove_the_file(site: &Site) {
    std::fs::remove_file(site.path("d/g.yaml")).unwrap();
}

fn hide_the_prefix(site: &Site) {
    mode(&site.path("d"), 0o000);
}

fn show_the_prefix(site: &Site) {
    mode(&site.path("d"), 0o700);
}

fn leave_it(_: &Site) {}

#[rstest]
#[case::the_file_is_not_readable(KEY_ENTRY, hide_the_file, show_the_file)]
#[case::the_file_does_not_parse(KEY_ENTRY, break_the_file, leave_it)]
#[case::the_file_is_removed(KEY_ENTRY, remove_the_file, leave_it)]
#[case::the_prefix_is_not_listable(PREFIX_ENTRY, hide_the_prefix, show_the_prefix)]
fn the_flag_set_of_the_bootstrap_file_is_kept_over_a_restart(
    #[case] entry: &'static str,
    #[case] damage: fn(&Site),
    #[case] repair: fn(&Site),
) {
    let mut site = Site::new();
    site.more = entry.into();
    std::fs::create_dir(site.path("d")).unwrap();
    std::fs::write(site.path("d/g.yaml"), flag(5)).unwrap();
    let relay = site.start();
    // the public flag set file loses its flag key to the `flags` block: an invalid flag set file, so `degraded`
    assert!(relay.readyz_says("degraded"), "{}", site.log());
    // semaphore `notePublic`: the block has no keys, so it is named as public, once. The source may answer before
    // the block is read, and then its set, public until it loses, was named too
    assert!(
        until(|| site
            .log()
            .contains("the flags section of the bootstrap file")),
        "{}",
        site.log()
    );
    let log = site.log();
    let named: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("flag set is served without an API key (public)"))
        .filter(|line| line.contains("the flags section of the bootstrap file"))
        .collect();
    assert_eq!(named.len(), 1, "{log}");
    assert!(named[0].contains("default"), "{}", named[0]);
    relay.stop();

    damage(&site);
    for restart in ["first", "second"] {
        let relay = site.start();
        assert!(until(|| relay.request("GET /readyz", "").is_some()));
        let answered = until(|| relay.value().contains("\"value\":5"));
        relay.stop();
        assert!(answered, "{restart}: {}", site.log());
    }
    repair(&site);
}

/// Whether a directory of mode 000 can still be listed, as it can by root: the rows that need one are skipped then.
fn modes_are_not_enforced() -> bool {
    let dir = tempfile::tempdir().unwrap();
    mode(dir.path(), 0o000);
    let listed = std::fs::read_dir(dir.path()).is_ok();
    mode(dir.path(), 0o700);
    listed
}

/// The test keys of the flag sets `a` and `b`, as the recorded directories hold them.
fn key_of(set: &str) -> String {
    word_of(if set == "a" { OLD_KEY } else { NEW_KEY })
}

/// The site the directories of `cache-go-sets` were recorded on.
fn two_sets() -> Site {
    let site = Site::new();
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    for set in ["a", "b"] {
        std::fs::write(
            site.path(&format!("flagsets/{set}.yaml")),
            format!("apiKeys: [{}]\nflags:\n  - key: f.yaml\n", key_of(set)),
        )
        .unwrap();
    }
    site
}

struct RecordedSet {
    name: &'static str,
    version: &'static [u8],
    snapshot: &'static [u8],
    objects: &'static [(&'static str, &'static [u8])],
}

const CACHE_GO_SETS: &[RecordedSet] = &[
    RecordedSet {
        name: "empty",
        version: include_bytes!("fixtures/cache-go-sets/empty/VERSION"),
        snapshot: include_bytes!("fixtures/cache-go-sets/empty/snapshot.json"),
        objects: &[],
    },
    RecordedSet {
        name: "removed",
        version: include_bytes!("fixtures/cache-go-sets/removed/VERSION"),
        snapshot: include_bytes!("fixtures/cache-go-sets/removed/snapshot.json"),
        objects: &[
            (
                "7ad5c7ddb801080666e14f21462a9b67e24800e81cdc29ef44ac4dec15fa41aa",
                include_bytes!(
                    "fixtures/cache-go-sets/removed/objects/7ad5c7ddb801080666e14f21462a9b67e24800e81cdc29ef44ac4dec15fa41aa.b64"
                ),
            ),
            (
                "e71297d241f75098a3593e391efd58100f3957191ef883bc0bede0d00e449d38",
                include_bytes!(
                    "fixtures/cache-go-sets/removed/objects/e71297d241f75098a3593e391efd58100f3957191ef883bc0bede0d00e449d38.b64"
                ),
            ),
        ],
    },
    RecordedSet {
        name: "two",
        version: include_bytes!("fixtures/cache-go-sets/two/VERSION"),
        snapshot: include_bytes!("fixtures/cache-go-sets/two/snapshot.json"),
        objects: &[
            (
                "7ad5c7ddb801080666e14f21462a9b67e24800e81cdc29ef44ac4dec15fa41aa",
                include_bytes!(
                    "fixtures/cache-go-sets/two/objects/7ad5c7ddb801080666e14f21462a9b67e24800e81cdc29ef44ac4dec15fa41aa.b64"
                ),
            ),
            (
                "914779bddff1efdbbe7d8655eb2b7fa8a617565a71d1a84c20c9777bb0d22716",
                include_bytes!(
                    "fixtures/cache-go-sets/two/objects/914779bddff1efdbbe7d8655eb2b7fa8a617565a71d1a84c20c9777bb0d22716.b64"
                ),
            ),
            (
                "e71297d241f75098a3593e391efd58100f3957191ef883bc0bede0d00e449d38",
                include_bytes!(
                    "fixtures/cache-go-sets/two/objects/e71297d241f75098a3593e391efd58100f3957191ef883bc0bede0d00e449d38.b64"
                ),
            ),
        ],
    },
];

fn recorded(name: &str) -> &'static RecordedSet {
    CACHE_GO_SETS.iter().find(|set| set.name == name).unwrap()
}

/// The kind of the manifest of a snapshot file and the name and kind of each object it lists.
fn manifest(snapshot: &str) -> (String, Vec<String>) {
    let (_, rest) = snapshot.split_once("\"snapshot\":\"").unwrap();
    let (encoded, _) = rest.split_once('"').unwrap();
    let document: serde_json::Value =
        serde_json::from_slice(&BASE64_STANDARD.decode(encoded).unwrap()).unwrap();
    let text = |value: &serde_json::Value| value.as_str().unwrap().to_owned();
    let objects = document["objects"].as_array().unwrap();
    let listed = objects
        .iter()
        .map(|object| format!("{} {}", text(&object["kind"]), text(&object["name"])))
        .collect();
    (text(&document["kind"]), listed)
}

/// With the source down: the state, and the status each key gets.
fn served_while_down(site: &Site, state: &str) -> [String; 2] {
    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    assert!(relay.readyz_says(state), "{state}: {}", site.log());
    let answers = ["a", "b"].map(|set| {
        relay
            .value_of(&key_of(set))
            .chars()
            .skip("HTTP/1.1 ".len())
            .take(3)
            .collect()
    });
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    answers
}

#[rstest]
#[case::two("two", &[], "degraded", ["200", "200"], &["flags f-9646d8b9dc59-e71297d2", "flagSets s-b25a0fb5f0af", "flagSets s-f6de497cb3dd"])]
#[case::removed("removed", &["a"], "degraded", ["401", "200"], &["flags f-9646d8b9dc59-e71297d2", "flagSets s-f6de497cb3dd"])]
#[case::empty("empty", &["a", "b"], "flag-source-unread", ["401", "401"], &[])]
fn the_copy_written_here_serves_after_a_removal(
    #[case] directory: &str,
    #[case] removed: &[&str],
    #[case] state: &str,
    #[case] want: [&str; 2],
    #[case] listed: &[&str],
) {
    if modes_are_not_enforced() {
        return;
    }
    // semaphore wrote: the older format, so nothing is served from it
    let site = two_sets();
    let fixture = recorded(directory);
    std::fs::create_dir_all(site.path("cache/objects")).unwrap();
    std::fs::write(site.path("cache/VERSION"), fixture.version).unwrap();
    std::fs::write(site.path("cache/snapshot.json"), fixture.snapshot).unwrap();
    for (name, encoded) in fixture.objects {
        let body = BASE64_STANDARD.decode(encoded).unwrap();
        std::fs::write(site.path(&format!("cache/objects/{name}")), body).unwrap();
    }
    assert_eq!(
        served_while_down(&site, "flag-source-unread"),
        ["401", "401"],
        "written by semaphore"
    );

    // this relay writes: a removal while it runs
    let mut site = two_sets();
    site.more = "  pollInterval: 1s\n".into();
    let relay = site.start();
    assert!(relay.readyz_says("serving"), "{}", site.log());
    for set in removed {
        std::fs::remove_file(site.path(&format!("flagsets/{set}.yaml"))).unwrap();
    }
    for set in removed {
        assert!(
            until(|| relay.value_of(&key_of(set)).starts_with("HTTP/1.1 401")),
            "{}",
            site.log()
        );
    }
    relay.stop();
    let (kind, objects) = manifest(&site.snapshot());
    assert_eq!(
        (kind.as_str(), objects),
        (
            "Manifest",
            listed.iter().copied().map(str::to_owned).collect()
        ),
        "written here"
    );
    assert_eq!(served_while_down(&site, state), want, "written here");
}

/// `more` is more of the bootstrap file, `set` what the flag set file `flagsets/s.yaml` holds, `beside` a second flag set
/// that can be read.
struct Refusal {
    more: &'static str,
    set: &'static str,
    unreadable: &'static str,
    state: &'static str,
    status: &'static str,
    asks_with_key: bool,
    beside: bool,
}

const ONE_FILE: &str = "flags:\n  - key: f.yaml\n";

#[rstest]
#[case::the_file_of_the_flags_block(Refusal {
    more: KEY_ENTRY,
    set: ONE_FILE,
    unreadable: "d/g.yaml",
    state: "degraded",
    status: "401",
    asks_with_key: false,
    beside: false,
})]
#[case::the_prefix_of_the_flags_block(Refusal {
    more: PREFIX_ENTRY,
    set: ONE_FILE,
    unreadable: "d",
    state: "degraded",
    status: "401",
    asks_with_key: false,
    beside: false,
})]
#[case::the_prefix_of_a_flag_set(Refusal {
    more: "",
    set: "flags:\n  - prefix: d/\n",
    unreadable: "d",
    state: "degraded",
    status: "401",
    asks_with_key: true,
    beside: false,
})]
// never read, so there is no last content to stand in
#[case::the_only_flag_file_of_a_flag_set(Refusal {
    more: "",
    set: ONE_FILE,
    unreadable: "f.yaml",
    state: "degraded",
    status: "401",
    asks_with_key: true,
    beside: false,
})]
#[case::one_of_the_flag_files_of_a_flag_set(Refusal {
    more: "",
    set: "flags:\n  - key: f.yaml\n  - key: d/g.yaml\n",
    unreadable: "f.yaml",
    state: "degraded",
    status: "200",
    asks_with_key: true,
    beside: false,
})]
#[case::a_flag_set_file_beside_another(Refusal {
    more: "",
    set: ONE_FILE,
    unreadable: "flagsets/s.yaml",
    state: "degraded",
    status: "401",
    asks_with_key: true,
    beside: true,
})]
fn a_file_or_prefix_that_cannot_be_read_is_answered_as_semaphore_answers_it(#[case] case: Refusal) {
    if modes_are_not_enforced() {
        return;
    }
    let mut site = Site::new();
    site.more = case.more.into();
    std::fs::create_dir(site.path("d")).unwrap();
    std::fs::write(site.path("d/g.yaml"), flag(5)).unwrap();
    let key = key_of("a");
    // the flag set `s` takes a key: without one, only the `flags` block could answer
    let text = format!("apiKeys: [{key}]\n{}", case.set);
    std::fs::write(site.path("flagsets/s.yaml"), text).unwrap();
    if case.beside {
        let other = format!("apiKeys: [{}]\nflags:\n  - key: f.yaml\n", key_of("b"));
        std::fs::write(site.path("flagsets/t.yaml"), other).unwrap();
    }
    let asked = if case.asks_with_key { &key } else { "" };
    mode(&site.path(case.unreadable), 0o000);
    let relay = site.start();
    let state = relay.readyz_says(case.state);
    let answer = relay.value_of(asked);
    relay.stop();
    mode(&site.path(case.unreadable), 0o700);
    assert!(state, "{}", site.log());
    assert!(
        answer.starts_with(&format!("HTTP/1.1 {}", case.status)),
        "{answer}"
    );
}

/// Whether `mkfifo` made one in place of what was at `path`; false when the machine has no such command.
fn replace_with_fifo(path: &Path) -> bool {
    std::fs::remove_file(path).unwrap();
    Command::new("mkfifo")
        .arg(path)
        .status()
        .is_ok_and(|status| status.success())
}

/// semaphore starts and serves with each of these; a FIFO at `LOCK` once left the relay `starting` and deaf to SIGTERM.
#[rstest]
#[case::lock("LOCK")]
#[case::version("VERSION")]
#[case::snapshot("snapshot.json")]
fn a_fifo_in_the_cache_directory_never_holds_the_start_or_the_stop(#[case] name: &str) {
    let site = saved();
    if !replace_with_fifo(&site.path("cache").join(name)) {
        return;
    }
    let relay = site.start();
    assert!(relay.readyz_says("serving"), "{}", site.log());
    assert!(relay.value().contains("\"value\":1"));
    relay.stop();
}

#[rstest]
#[case::a_flag_file("f.yaml")]
#[case::a_set_file("flagsets/s.yaml")]
fn a_fifo_in_place_of_a_file_of_the_source_ends_the_pass(#[case] at: &str) {
    let mut site = Site::new();
    site.more = "  pollInterval: 1s\n".into();
    let relay = site.start();
    assert!(relay.readyz_says("serving"), "{}", site.log());
    if !replace_with_fifo(&site.path(at)) {
        return;
    }
    // semaphore keeps what it served: the file is refused, not gone
    assert!(
        until(|| site.log().contains("the store refuses the object")),
        "{}",
        site.log()
    );
    assert!(relay.value().contains("\"value\":1"));
    // the lane is not stuck: a removed set is still withdrawn
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    assert!(relay.readyz_says("empty"), "{}", site.log());
    relay.stop();
}

#[rstest]
fn a_broken_file_of_a_restored_flag_set_does_not_beat_a_readable_one() {
    let site = Site::new();
    std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
    let key = keyed_set(&site, "flagsets/a.yaml");
    let answer = ask(&site, "serving", &key);
    assert!(answer.contains("\"value\":1"), "{answer}");

    std::fs::write(site.path("g.yaml"), flag(2)).unwrap();
    std::fs::write(
        site.path("flagsets/b.yaml"),
        format!("apiKeys: [{key}]\nflags:\n  - key: g.yaml\n"),
    )
    .unwrap();
    std::fs::write(site.path("flagsets/a.yaml"), "name: [\n").unwrap();
    let answer = ask(&site, "degraded", &key);
    assert!(answer.contains("\"value\":2"), "{answer}");
}

#[rstest]
fn every_cache_go_file_is_embedded(#[files("tests/fixtures/cache-go/**/*")] path: PathBuf) {
    let text = path.to_str().unwrap();
    let rel = text.split_once("fixtures/cache-go/").unwrap().1;
    assert!(
        CACHE_GO_FILES.iter().any(|(name, _)| *name == rel),
        "cache-go fixture {rel} is not listed in CACHE_GO_FILES"
    );
}

#[rstest]
fn every_cache_go_set_file_is_embedded(
    #[files("tests/fixtures/cache-go-sets/**/*")]
    #[exclude("README\\.md$")]
    path: PathBuf,
) {
    let text = path.to_str().unwrap();
    let rel = text.split_once("fixtures/cache-go-sets/").unwrap().1;
    let (set_name, rest) = rel.split_once('/').unwrap();
    let set = recorded(set_name);
    let listed = match rest {
        "VERSION" | "snapshot.json" => true,
        object => object.strip_prefix("objects/").is_some_and(|file| {
            let key = file.strip_suffix(".b64").unwrap_or(file);
            set.objects.iter().any(|(name, _)| *name == key)
        }),
    };
    assert!(
        listed,
        "cache-go-sets fixture {rel} is not listed in CACHE_GO_SETS"
    );
}
