//! The queue of connections that wait to be accepted: every listener asks for the system's maximum, as Go's
//! `net.Listen` does. The kernel reports the queue of a listening socket (`ss`), and takes connections up to it while
//! the relay is stopped and nothing is accepted: a connect that does not fit the queue does not end.

#![cfg(target_os = "linux")]

#[cfg(test)]
mod rows {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    use semaffore::app::listen_queue;
    use semaffore_testhelpers::{free_port, scaled};

    /// The bound of one wait, before the factor of a sanitized build.
    const BOUND: Duration = Duration::from_secs(20);
    /// Well above the 128 of `TcpListener::bind`, and below the usual limit of 1024 open files. The 1024 the relay
    /// asked for once is told apart by the queue the kernel reports.
    const MANY: usize = 300;
    const SET: &str =
        "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n";

    /// The relay, killed when the row ends (a stopped process is killed too).
    struct Relay(Child);

    impl Drop for Relay {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn every_listener_queues_as_many_connections_as_the_system_allows() {
        let most: usize = std::fs::read_to_string("/proc/sys/net/core/somaxconn")
            .expect("somaxconn")
            .trim()
            .parse()
            .expect("a number");
        let count = most.min(MANY);
        // the host of the main and of the ops listener, as the file writes it
        for (main_host, ops_host) in [("127.0.0.1", ""), ("", "localhost")] {
            let dir = tempfile::tempdir().expect("tempdir");
            std::fs::create_dir(dir.path().join("flagsets")).expect("dir");
            std::fs::write(dir.path().join("flagsets").join("s.yaml"), SET).expect("set");
            let (main, ops) = (free_port(), free_port());
            let config = dir.path().join("bootstrap.yaml");
            std::fs::write(
                &config,
                format!(
                    "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"{main_host}:{main}\"}}\n    - {{name: ops, role: ops, address: \"{ops_host}:{ops}\"}}\n",
                    dir.path().display()
                ),
            )
            .expect("bootstrap");
            let log = dir.path().join("relay.log");
            let out = std::fs::File::create(&log).expect("log");
            let relay = Relay(
                Command::new(env!("CARGO_BIN_EXE_semaffore"))
                    .env_clear()
                    .env("SEMAPHORE_CONFIG", &config)
                    .stdout(Stdio::from(out.try_clone().expect("log")))
                    .stderr(Stdio::from(out))
                    .spawn()
                    .expect("start"),
            );
            let started = Instant::now();
            while !std::fs::read_to_string(&log)
                .unwrap_or_default()
                .contains("ops listening")
            {
                assert!(
                    started.elapsed() < scaled(BOUND),
                    "no start: {}",
                    std::fs::read_to_string(&log).unwrap_or_default()
                );
                std::thread::yield_now();
            }
            for (port, host) in [(main, main_host), (ops, ops_host)] {
                let pid = relay.0.id().to_string();
                assert_eq!(
                    queue_of(port),
                    most,
                    "host {host:?}: the queue of the listening socket"
                );
                signal("STOP", &pid);
                // `localhost` may be either loopback address: the one the relay took answers
                let address: SocketAddr = ["127.0.0.1", "[::1]"]
                    .iter()
                    .filter_map(|ip| format!("{ip}:{port}").parse().ok())
                    .find(|address| TcpStream::connect_timeout(address, scaled(BOUND)).is_ok())
                    .expect("the listener takes a connection");
                let mut waiting = Vec::new();
                let mut refused = None;
                while waiting.len() + 1 < count {
                    match TcpStream::connect_timeout(&address, scaled(BOUND)) {
                        Ok(stream) => waiting.push(stream),
                        Err(error) => {
                            refused = Some(error);
                            break;
                        }
                    }
                }
                signal("CONT", &pid);
                assert_eq!(
                    waiting.len() + 1,
                    count,
                    "host {host:?}: connections queued while nothing is accepted: {refused:?}"
                );
                // the listener still serves once it goes on
                let mut stream = TcpStream::connect(address).expect("connect");
                stream
                    .set_read_timeout(Some(scaled(BOUND)))
                    .expect("timeout");
                stream
                    .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                    .expect("write");
                let mut answer = String::new();
                stream.read_to_string(&mut answer).expect("read");
                assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
            }
        }
    }

    /// The queue the kernel holds for the one listening socket on `port`: the `Send-Q` column of `ss`.
    fn queue_of(port: u16) -> usize {
        let output = Command::new("ss")
            .args(["-H", "-l", "-t", "-n", &format!("sport = :{port}")])
            .output()
            .expect("ss");
        let text = String::from_utf8_lossy(&output.stdout);
        text.split_whitespace()
            .nth(2)
            .and_then(|queue| queue.parse().ok())
            .unwrap_or_else(|| panic!("no listener on {port}: {text}"))
    }

    #[test]
    fn the_queue_asked_for_is_the_system_value_with_go_s_fallback() {
        let cases: [(&str, Option<&str>, i32); 7] = [
            ("the value of the file", Some("4096\n"), 4096),
            ("above 16 bits", Some("1048576\n"), 1_048_576),
            ("no file", None, 128),
            ("an empty file", Some(""), 128),
            ("zero", Some("0\n"), 128),
            ("not a number", Some("many\n"), 128),
            ("too large for Go", Some("16777215\n"), 128),
        ];
        for (name, somaxconn, want) in cases {
            assert_eq!(listen_queue(somaxconn), want, "{name}");
        }
    }

    fn signal(name: &str, pid: &str) {
        let status = Command::new("kill")
            .args([&format!("-{name}"), pid])
            .status()
            .expect("kill");
        assert!(status.success(), "kill -{name}");
    }
}
