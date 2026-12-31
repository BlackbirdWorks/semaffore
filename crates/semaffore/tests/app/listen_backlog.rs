//! The queue of connections that wait to be accepted: every listener asks for the system's maximum, as Go's
//! `net.Listen` does. The kernel reports the queue of a listening socket (`ss`), and takes connections up to it while
//! the relay is stopped and nothing is accepted: a connect that does not fit the queue does not end.

#[cfg(test)]
mod rows {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::process::{Child, Command, Stdio};
    use std::time::Instant;

    use rstest::rstest;

    use semaffore::app::listen_queue;
    use semaffore_testhelpers::{free_port, test_timeout};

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

    /// The hosts of the main and of the ops listener, as the file writes them.
    #[rstest]
    #[case::an_address_and_no_host("127.0.0.1", "")]
    #[case::no_host_and_a_name("", "localhost")]
    fn every_listener_queues_as_many_connections_as_the_system_allows(
        #[case] main_host: &str,
        #[case] ops_host: &str,
    ) {
        let most: usize = std::fs::read_to_string("/proc/sys/net/core/somaxconn")
            .expect("somaxconn")
            .trim()
            .parse()
            .expect("a number");
        let count = most.min(MANY);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join("flagsets")).expect("dir");
        std::fs::write(dir.path().join("flagsets").join("s.yaml"), SET).expect("set");
        let (main, ops) = (free_port(), free_port());
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(
            &config,
            include_str!("../fixtures/listen_backlog_01.txt")
                .replacen("@_@", &(dir.path().display()).to_string(), 1)
                .replace("@main_host@", main_host)
                .replace("@main@", &main.to_string())
                .replace("@ops_host@", ops_host)
                .replace("@ops@", &ops.to_string()),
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
                started.elapsed() < test_timeout(),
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
                .find(|address| TcpStream::connect_timeout(address, test_timeout()).is_ok())
                .expect("the listener takes a connection");
            let mut waiting = Vec::new();
            let mut refused = None;
            while waiting.len().saturating_add(1) < count {
                match TcpStream::connect_timeout(&address, test_timeout()) {
                    Ok(stream) => waiting.push(stream),
                    Err(error) => {
                        refused = Some(error);
                        break;
                    }
                }
            }
            signal("CONT", &pid);
            assert_eq!(
                waiting.len().saturating_add(1),
                count,
                "host {host:?}: connections queued while nothing is accepted: {refused:?}"
            );
            // the listener still serves once it goes on
            let mut stream = TcpStream::connect(address).expect("connect");
            stream
                .set_read_timeout(Some(test_timeout()))
                .expect("timeout");
            stream
                .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .expect("write");
            let mut answer = String::new();
            stream.read_to_string(&mut answer).expect("read");
            assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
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

    mod listen_queue {
        use super::{listen_queue, rstest};

        #[rstest]
        #[case::the_value_of_the_file(Some("4096\n"), 4096)]
        #[case::above_16_bits(Some("1048576\n"), 1_048_576)]
        #[case::no_file(None, 128)]
        #[case::an_empty_file(Some(""), 128)]
        #[case::zero(Some("0\n"), 128)]
        #[case::not_a_number(Some("many\n"), 128)]
        #[case::too_large_for_go(Some("16777215\n"), 128)]
        fn the_queue_asked_for_is_the_system_value_with_go_s_fallback(
            #[case] somaxconn: Option<&str>,
            #[case] want: i32,
        ) {
            assert_eq!(listen_queue(somaxconn), want);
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
