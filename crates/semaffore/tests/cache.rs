//! `cacheDir` through the real binary: what is served is saved and served again while the source cannot be listed; a
//! damaged or unusable directory never stops the start. The source is made unlistable by its mode, as for semaphore.

#![cfg(test)]

use std::borrow::Cow;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use semaffore_testhelpers::{free_port, scaled, signal_target};

/// The longest a test waits for something that has to happen, before the factor of a sanitized build
/// (`SEMAFFORE_TEST_SLOW`) is applied: a guard against a hang, never a pause or a measure of the relay.
const GUARD: Duration = Duration::from_secs(60);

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
        let text = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {root}}}\n{apart}flagSets:\n  jitter: 0\n  sources:\n{sources}{more}cacheDir: {root}/cache\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
            root = self.dir.path().display()
        );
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
        let guard = scaled(GUARD);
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
    let guard = scaled(GUARD);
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

#[test]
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

#[test]
fn a_damaged_copy_is_not_served() {
    struct Case {
        name: &'static str,
        damage: fn(&Site),
        want_log: &'static str,
    }
    if modes_are_not_enforced() {
        return;
    }
    let cases = [
        Case {
            name: "corrupt snapshot",
            damage: |site| std::fs::write(site.path("cache/snapshot.json"), "garbage").unwrap(),
            want_log: "is corrupt, starting empty",
        },
        Case {
            name: "missing object",
            damage: |site| std::fs::remove_file(&site.objects()[0]).unwrap(),
            want_log: "objects discarded",
        },
        Case {
            name: "a flag set that cannot be built from what is left",
            damage: |site| std::fs::remove_file(&site.objects()[0]).unwrap(),
            want_log: "cannot be built, starting empty",
        },
        Case {
            name: "truncated object",
            damage: |site| std::fs::write(&site.objects()[0], "x").unwrap(),
            want_log: "objects discarded",
        },
        Case {
            name: "wrong checksum",
            damage: |site| {
                let path = &site.objects()[0];
                let mut body = std::fs::read(path).unwrap();
                body[0] ^= 1;
                std::fs::write(path, body).unwrap();
            },
            want_log: "objects discarded",
        },
        Case {
            name: "another layout version",
            damage: |site| std::fs::write(site.path("cache/VERSION"), "other 9\n").unwrap(),
            want_log: "cache directory refused",
        },
    ];
    for case in cases {
        let site = saved();
        (case.damage)(&site);
        mode(&site.path("flagsets"), 0o000);
        let relay = site.start();
        let unready = relay.readyz_says("flag-source-unread");
        relay.stop();
        mode(&site.path("flagsets"), 0o700);
        assert!(unready, "{}: {}", case.name, site.log());
        assert!(
            site.log().contains(case.want_log),
            "{}: {}",
            case.name,
            site.log()
        );
    }
}

#[test]
fn a_directory_that_cannot_be_used_does_not_stop_the_start() {
    struct Case {
        name: &'static str,
        prepare: fn(&Site),
        want_log: &'static str,
    }
    let cases = [
        Case {
            name: "a file",
            prepare: |site| std::fs::write(site.path("cache"), "x").unwrap(),
            want_log: "cache directory refused",
        },
        Case {
            name: "foreign files",
            prepare: |site| {
                std::fs::create_dir(site.path("cache")).unwrap();
                std::fs::write(site.path("cache/mine"), "x").unwrap();
            },
            want_log: "cache directory refused",
        },
        Case {
            name: "read only",
            prepare: |site| {
                std::fs::create_dir(site.path("cache")).unwrap();
                mode(&site.path("cache"), 0o500);
            },
            want_log: "cache directory refused",
        },
    ];
    for case in cases {
        // a process that bypasses directory modes can write a read only directory
        if case.name == "read only" && modes_are_not_enforced() {
            continue;
        }
        let site = Site::new();
        (case.prepare)(&site);
        let relay = site.start();
        let serving = relay.readyz_says("serving");
        let logged = until(|| site.log().contains(case.want_log));
        relay.stop();
        if site.path("cache").is_dir() {
            mode(&site.path("cache"), 0o700);
        }
        assert!(serving && logged, "{}: {}", case.name, site.log());
    }
}

/// The fixture is a directory that semaphore wrote: its format is the one this relay wrote before the records said
/// where their content was read from. It is another program's data: not served, and not written to.
#[test]
fn a_copy_in_the_older_format_is_left_as_it_is_with_one_line() {
    if modes_are_not_enforced() {
        return;
    }
    let site = Site::new();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cache-go");
    std::fs::create_dir_all(site.path("cache/objects")).unwrap();
    for name in ["VERSION", "snapshot.json"] {
        std::fs::copy(fixture.join(name), site.path("cache").join(name)).unwrap();
    }
    for entry in std::fs::read_dir(fixture.join("objects")).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(
            entry.path(),
            site.path("cache/objects").join(entry.file_name()),
        )
        .unwrap();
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

#[test]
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
#[test]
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

#[test]
fn a_public_copy_of_the_flags_block_is_not_served_once_the_block_has_keys() {
    if modes_are_not_enforced() {
        return;
    }
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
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

/// A flag set file in `dir` that only the decoded key opens.
fn keyed_set(site: &Site, path: &str) -> String {
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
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

#[test]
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

#[test]
fn a_change_of_only_an_api_key_is_saved_and_restored() {
    if modes_are_not_enforced() {
        return;
    }
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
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

struct KeyChange {
    name: &'static str,
    /// The keys of the flag set `a` at first, empty for a public set.
    before: &'static str,
    change: fn(&Site, [&str; 3]),
    /// The keys, as indexes into the three test keys (`None`: no key): one that answers after the change and
    /// after the restart, and one that is refused both times.
    live: usize,
    refused: Option<usize>,
}

fn key_changes() -> [KeyChange; 6] {
    [
        KeyChange {
            name: "the set is removed",
            before: "old",
            change: |site, _| std::fs::remove_file(site.path("flagsets/a.yaml")).unwrap(),
            live: 2,
            refused: Some(0),
        },
        KeyChange {
            name: "the set is renamed and its key rotated",
            before: "old",
            change: |site, keys| {
                std::fs::remove_file(site.path("flagsets/a.yaml")).unwrap();
                write_set(site, "flagsets/c.yaml", keys[1]);
            },
            live: 2,
            refused: Some(0),
        },
        KeyChange {
            name: "the new keys are not valid",
            before: "old",
            change: |site, _| write_set(site, "flagsets/a.yaml", "\"\""),
            live: 2,
            refused: Some(0),
        },
        KeyChange {
            name: "a set loses its claim",
            before: "old",
            change: |site, keys| write_set(site, "flagsets/b.yaml", keys[0]),
            live: 0,
            refused: Some(2),
        },
        KeyChange {
            name: "the key is rotated",
            before: "old",
            change: |site, keys| write_set(site, "flagsets/a.yaml", keys[1]),
            live: 1,
            refused: Some(0),
        },
        KeyChange {
            name: "a public set gets a key",
            before: "",
            change: |site, keys| write_set(site, "flagsets/a.yaml", keys[1]),
            live: 1,
            refused: None,
        },
    ]
}

#[test]
fn a_key_the_relay_refuses_is_not_restored_while_another_connection_was_never_read() {
    if modes_are_not_enforced() {
        return;
    }
    // the first key of `a`, its next key and the key of `b`
    let [old, new, other] = ["a2V5LWFhYQ==", "a2V5LWJiYg==", "a2V5LWNjYw=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    let keys = [old.as_str(), new.as_str(), other.as_str()];
    for case in key_changes() {
        let mut site = Site::new();
        std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
        let before = if case.before.is_empty() { "" } else { keys[0] };
        write_set(&site, "flagsets/a.yaml", before);
        write_set(&site, "flagsets/b.yaml", keys[2]);
        let live = keys[case.live];
        let refused = case.refused.map_or("", |key| keys[key]);

        let relay = site.start();
        assert!(
            relay.readyz_says("serving"),
            "{}: {}",
            case.name,
            site.log()
        );
        relay.stop();

        site.apart = true;
        std::fs::create_dir_all(site.path("apart/flagsets")).unwrap();
        mode(&site.path("apart/flagsets"), 0o000);
        (case.change)(&site, keys);
        let relay = site.start();
        // the live key first: until the restored state is published every key gets 401, so only a 401 after a 200
        // is the refusal of this run, and only then is it in the copy the stop leaves
        let changed = until(|| {
            relay.value_of(live).starts_with("HTTP/1.1 200")
                && relay.value_of(refused).starts_with("HTTP/1.1 401")
        });
        let unread = relay.readyz_says("flag-source-unread");
        relay.stop();
        assert!(changed && unread, "{}: {}", case.name, site.log());

        mode(&site.path("flagsets"), 0o000);
        let relay = site.start();
        // the restored state is served once the live key answers
        let restored = until(|| relay.value_of(live).starts_with("HTTP/1.1 200"));
        let answer = relay.value_of(refused);
        relay.stop();
        mode(&site.path("flagsets"), 0o700);
        mode(&site.path("apart/flagsets"), 0o700);
        assert!(restored, "{}: {}", case.name, site.log());
        assert!(
            answer.starts_with("HTTP/1.1 401"),
            "{}: {answer}",
            case.name
        );
    }
}

#[test]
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

#[test]
fn the_flag_set_of_the_bootstrap_file_is_kept_over_a_restart() {
    struct Case {
        name: &'static str,
        entry: &'static str,
        damage: fn(&Site),
        repair: fn(&Site),
    }
    let cases = [
        Case {
            name: "the file is not readable",
            entry: "flags:\n  sources:\n    - {connection: control, key: d/g.yaml}\n",
            damage: |site| mode(&site.path("d/g.yaml"), 0o000),
            repair: |site| mode(&site.path("d/g.yaml"), 0o600),
        },
        Case {
            name: "the file does not parse",
            entry: "flags:\n  sources:\n    - {connection: control, key: d/g.yaml}\n",
            damage: |site| std::fs::write(site.path("d/g.yaml"), "f: [").unwrap(),
            repair: |_| {},
        },
        Case {
            name: "the file is removed",
            entry: "flags:\n  sources:\n    - {connection: control, key: d/g.yaml}\n",
            damage: |site| std::fs::remove_file(site.path("d/g.yaml")).unwrap(),
            repair: |_| {},
        },
        Case {
            name: "the prefix is not listable",
            entry: "flags:\n  sources:\n    - {connection: control, prefix: d/}\n",
            damage: |site| mode(&site.path("d"), 0o000),
            repair: |site| mode(&site.path("d"), 0o700),
        },
    ];
    for case in cases {
        let mut site = Site::new();
        site.more = case.entry.into();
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
            "{}: {}",
            case.name,
            site.log()
        );
        let log = site.log();
        let named: Vec<&str> = log
            .lines()
            .filter(|line| line.contains("flag set is served without an API key (public)"))
            .filter(|line| line.contains("the flags section of the bootstrap file"))
            .collect();
        assert_eq!(named.len(), 1, "{}: {log}", case.name);
        assert!(named[0].contains("default"), "{}: {}", case.name, named[0]);
        relay.stop();

        (case.damage)(&site);
        for restart in ["first", "second"] {
            let relay = site.start();
            assert!(until(|| relay.request("GET /readyz", "").is_some()));
            let answered = until(|| relay.value().contains("\"value\":5"));
            relay.stop();
            assert!(answered, "{}, {restart}: {}", case.name, site.log());
        }
        (case.repair)(&site);
    }
}

/// Whether a directory of mode 000 can still be listed, as it can by root: the rows that need one are skipped then.
fn modes_are_not_enforced() -> bool {
    let dir = tempfile::tempdir().unwrap();
    mode(dir.path(), 0o000);
    let listed = std::fs::read_dir(dir.path()).is_ok();
    mode(dir.path(), 0o700);
    listed
}

/// The test keys of the flag sets `a` and `b` of the recorded directories.
fn key_of(set: &str) -> String {
    let encoded = if set == "a" {
        "a2V5LWFhYQ=="
    } else {
        "a2V5LWJiYg=="
    };
    String::from_utf8(BASE64.decode(encoded).unwrap()).unwrap()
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

fn recorded(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cache-go-sets")
        .join(name)
}

/// The manifest of a snapshot file, without what differs between two runs.
fn manifest(snapshot: &str, keep: &[&str]) -> Vec<String> {
    let (_, rest) = snapshot.split_once("\"snapshot\":\"").unwrap();
    let (encoded, _) = rest.split_once('"').unwrap();
    String::from_utf8(BASE64.decode(encoded).unwrap())
        .unwrap()
        .lines()
        .filter(|line| {
            keep.iter()
                .any(|start| line.trim_start().starts_with(start))
        })
        .map(|line| line.trim().to_owned())
        .collect()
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

#[test]
fn the_copy_written_here_serves_as_semaphore_after_a_removal() {
    struct Case {
        name: &'static str,
        removed: &'static [&'static str],
        state: &'static str,
        want: [&'static str; 2],
        /// The lines of the manifest both relays write alike.
        alike: &'static [&'static str],
    }
    if modes_are_not_enforced() {
        return;
    }
    let cases = [
        Case {
            name: "two",
            removed: &[],
            state: "degraded",
            want: ["200", "200"],
            alike: &["- name:", "kind:", "connection:"],
        },
        Case {
            name: "removed",
            removed: &["a"],
            state: "degraded",
            want: ["401", "200"],
            alike: &["- name:", "kind:", "connection:"],
        },
        Case {
            name: "empty",
            removed: &["a", "b"],
            state: "flag-source-unread",
            want: ["401", "401"],
            alike: &["apiVersion:", "kind:", "channel:", "objects:"],
        },
    ];
    for case in cases {
        // semaphore wrote: the older format, so nothing is served from it
        let site = two_sets();
        let fixture = recorded(case.name);
        std::fs::create_dir_all(site.path("cache/objects")).unwrap();
        for file in ["VERSION", "snapshot.json"] {
            std::fs::copy(fixture.join(file), site.path("cache").join(file)).unwrap();
        }
        if let Ok(objects) = std::fs::read_dir(fixture.join("objects")) {
            for entry in objects {
                let path = entry.unwrap().path();
                let body = BASE64.decode(std::fs::read(&path).unwrap()).unwrap();
                let name = path.file_stem().unwrap();
                std::fs::write(site.path("cache/objects").join(name), body).unwrap();
            }
        }
        let theirs = site.snapshot();
        assert_eq!(
            served_while_down(&site, "flag-source-unread"),
            ["401", "401"],
            "{}: written by semaphore",
            case.name
        );

        // this relay writes: a removal while it runs
        let mut site = two_sets();
        site.more = "  pollInterval: 1s\n".into();
        let relay = site.start();
        assert!(relay.readyz_says("serving"), "{}", site.log());
        for set in case.removed {
            std::fs::remove_file(site.path(&format!("flagsets/{set}.yaml"))).unwrap();
        }
        for set in case.removed {
            assert!(
                until(|| relay.value_of(&key_of(set)).starts_with("HTTP/1.1 401")),
                "{}: {}",
                case.name,
                site.log()
            );
        }
        relay.stop();
        assert_eq!(
            manifest(&site.snapshot(), case.alike),
            manifest(&theirs, case.alike),
            "{}: written here",
            case.name
        );
        assert_eq!(
            served_while_down(&site, case.state),
            case.want,
            "{}: written here",
            case.name
        );
    }
}

struct Refusal {
    name: &'static str,
    /// More of the bootstrap file.
    more: &'static str,
    /// What the flag set file `flagsets/s.yaml` holds.
    set: &'static str,
    unreadable: &'static str,
    state: &'static str,
    status: &'static str,
    asks_with_key: bool,
    /// A second flag set that can be read.
    beside: bool,
}
fn unreadable_cases() -> [Refusal; 6] {
    [
        Refusal {
            name: "the file of the flags block",
            more: "flags:\n  sources:\n    - {connection: control, key: d/g.yaml}\n",
            set: "flags:\n  - key: f.yaml\n",
            unreadable: "d/g.yaml",
            state: "degraded",
            status: "401",
            asks_with_key: false,
            beside: false,
        },
        Refusal {
            name: "the prefix of the flags block",
            more: "flags:\n  sources:\n    - {connection: control, prefix: d/}\n",
            set: "flags:\n  - key: f.yaml\n",
            unreadable: "d",
            state: "degraded",
            status: "401",
            asks_with_key: false,
            beside: false,
        },
        Refusal {
            name: "the prefix of a flag set",
            more: "",
            set: "flags:\n  - prefix: d/\n",
            unreadable: "d",
            state: "degraded",
            status: "401",
            asks_with_key: true,
            beside: false,
        },
        // never read, so there is no last content to stand in
        Refusal {
            name: "the only flag file of a flag set",
            more: "",
            set: "flags:\n  - key: f.yaml\n",
            unreadable: "f.yaml",
            state: "degraded",
            status: "401",
            asks_with_key: true,
            beside: false,
        },
        Refusal {
            name: "one of the flag files of a flag set",
            more: "",
            set: "flags:\n  - key: f.yaml\n  - key: d/g.yaml\n",
            unreadable: "f.yaml",
            state: "degraded",
            status: "200",
            asks_with_key: true,
            beside: false,
        },
        Refusal {
            name: "a flag set file beside another",
            more: "",
            set: "flags:\n  - key: f.yaml\n",
            unreadable: "flagsets/s.yaml",
            state: "degraded",
            status: "401",
            asks_with_key: true,
            beside: true,
        },
    ]
}

#[test]
fn a_file_or_prefix_that_cannot_be_read_is_answered_as_semaphore_answers_it() {
    if modes_are_not_enforced() {
        return;
    }
    for case in unreadable_cases() {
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
        assert!(state, "{}: {}", case.name, site.log());
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {}", case.status)),
            "{}: {answer}",
            case.name
        );
    }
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
#[test]
fn a_fifo_in_the_cache_directory_never_holds_the_start_or_the_stop() {
    for name in ["LOCK", "VERSION", "snapshot.json"] {
        let site = saved();
        if !replace_with_fifo(&site.path("cache").join(name)) {
            return;
        }
        let relay = site.start();
        assert!(relay.readyz_says("serving"), "{name}: {}", site.log());
        assert!(relay.value().contains("\"value\":1"), "{name}");
        relay.stop();
    }
}

#[test]
fn a_fifo_in_place_of_a_file_of_the_source_ends_the_pass() {
    struct Case {
        name: &'static str,
        at: &'static str,
    }
    let cases = [
        Case {
            name: "a flag file",
            at: "f.yaml",
        },
        Case {
            name: "a set file",
            at: "flagsets/s.yaml",
        },
    ];
    for case in cases {
        let mut site = Site::new();
        site.more = "  pollInterval: 1s\n".into();
        let relay = site.start();
        assert!(
            relay.readyz_says("serving"),
            "{}: {}",
            case.name,
            site.log()
        );
        if !replace_with_fifo(&site.path(case.at)) {
            return;
        }
        // semaphore keeps what it served: the file is refused, not gone
        assert!(
            until(|| site.log().contains("the store refuses the object")),
            "{}: {}",
            case.name,
            site.log()
        );
        assert!(relay.value().contains("\"value\":1"), "{}", case.name);
        // the lane is not stuck: a removed set is still withdrawn
        std::fs::remove_file(site.path("flagsets/s.yaml")).unwrap();
        assert!(relay.readyz_says("empty"), "{}: {}", case.name, site.log());
        relay.stop();
    }
}

#[test]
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
