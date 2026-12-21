//! `cacheDir` through the real binary: what is served is saved and served again while the source cannot be listed; a
//! damaged or unusable directory never stops the start. The source is made unlistable by its mode, as for semaphore.

#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use semaffore_testhelpers::free_port;

const BOUND: Duration = Duration::from_secs(20);

fn flag(value: u8) -> String {
    format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n")
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A source directory, a cache directory and the bootstrap file of one relay.
struct Site {
    dir: tempfile::TempDir,
}

impl Site {
    fn new() -> Self {
        let site = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        std::fs::create_dir(site.path("flagsets")).unwrap();
        std::fs::write(site.path("flagsets/s.yaml"), "flags:\n  - key: f.yaml\n").unwrap();
        std::fs::write(site.path("f.yaml"), flag(1)).unwrap();
        site
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn start(&self) -> Relay {
        let port = free_port();
        let text = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {root}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\ncacheDir: {root}/cache\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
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
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        let length = body.len();
        write!(
            stream,
            "{head} HTTP/1.1\r\nhost: relay\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n{body}"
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
        self.request(
            "POST /ofrep/v1/evaluate/flags/f",
            "{\"context\":{\"targetingKey\":\"u\"}}",
        )
        .unwrap_or_default()
    }

    /// Stop with SIGTERM and wait for the exit.
    fn stop(mut self) {
        let status = Command::new("kill")
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success(), "kill");
        assert!(until(|| self.child.try_wait().unwrap().is_some()), "exit");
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
    while began.elapsed() < BOUND {
        if done() {
            return true;
        }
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

#[test]
fn a_directory_that_semaphore_wrote_is_served() {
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
    mode(&site.path("flagsets"), 0o000);
    let relay = site.start();
    let degraded = relay.readyz_says("degraded");
    let value = relay.value();
    relay.stop();
    mode(&site.path("flagsets"), 0o700);
    assert!(degraded, "{}", site.log());
    assert!(value.contains("\"value\":1"), "{value}");
}
