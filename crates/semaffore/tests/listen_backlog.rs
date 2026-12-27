//! The queue of connections that wait to be accepted: every listener asks for the system's maximum, as Go's
//! `net.Listen` does. The relay is stopped, so nothing is accepted and the kernel alone completes the connections:
//! a connect that does not fit the queue does not end.

#![cfg(target_os = "linux")]

#[cfg(test)]
mod rows {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    use semaffore_testhelpers::{free_port, scaled};

    /// The bound of one wait, before the factor of a sanitized build.
    const BOUND: Duration = Duration::from_secs(20);
    /// More than the 128 of `TcpListener::bind` and the 1024 the relay asked for once.
    const MANY: usize = 1100;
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
                signal("STOP", &pid);
                // `localhost` may be either loopback address: the one the relay took answers
                let address: SocketAddr = ["127.0.0.1", "[::1]"]
                    .iter()
                    .filter_map(|ip| format!("{ip}:{port}").parse().ok())
                    .find(|address| TcpStream::connect_timeout(address, scaled(BOUND)).is_ok())
                    .expect("the listener takes a connection");
                let mut waiting = Vec::new();
                while waiting.len() + 1 < count {
                    let Ok(stream) = TcpStream::connect_timeout(&address, scaled(BOUND)) else {
                        break;
                    };
                    waiting.push(stream);
                }
                signal("CONT", &pid);
                assert_eq!(
                    waiting.len() + 1,
                    count,
                    "host {host:?}: connections queued while nothing is accepted"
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

    fn signal(name: &str, pid: &str) {
        let status = Command::new("kill")
            .args([&format!("-{name}"), pid])
            .status()
            .expect("kill");
        assert!(status.success(), "kill -{name}");
    }
}
