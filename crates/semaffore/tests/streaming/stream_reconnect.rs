//! Streams on two relays over one folder: one is stopped with a drain delay, every client reconnects to the other and
//! ends on the newest state.

use semaffore_testhelpers::word_of;
use std::path::Path;
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::StreamExt as _;
use rstest::rstest;
use semaffore_testhelpers::free_port;
use semaffore_testhelpers::{wait_until, within_test_timeout};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

/// The key of the flag set.
const KEY_WORDS: &str = "reconnect word";
/// The clients of each transport.
const CLIENTS: usize = 8;

type WebSocket = tokio_tungstenite::WebSocketStream<LostWrites>;

/// The client's connection, on which a write that fails is taken as sent.
///
/// The client answers each ping as it reads it, and reads the pings ahead of the close frame. The relay waits a bounded
/// time for that answer, which a client held up on a loaded machine can miss: its answer is then refused, and that
/// error would end the read ahead of the close frame that is there to be read. Only reads tell how the relay ended the
/// socket.
struct LostWrites(TcpStream);

impl AsyncRead for LostWrites {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(context, buffer)
    }
}

impl AsyncWrite for LostWrites {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.0).poll_write(context, data);
        written.map(|written| Ok(written.unwrap_or(data.len())))
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(context)
    }
}

fn key() -> String {
    word_of(KEY_WORDS)
}

/// A relay process, stopped when dropped.
struct Relay {
    child: Child,
    port: u16,
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn relay(dir: &Path, name: &str) -> Relay {
    relay_draining(dir, name, "2s").await
}

/// A relay whose drain delay is `delay`.
async fn relay_draining(dir: &Path, name: &str, delay: &str) -> Relay {
    let port = free_port();
    let file = dir.join(format!("{name}.yaml"));
    std::fs::write(
        &file,
        include_str!("../fixtures/stream_reconnect_01.txt")
            .replacen("@_@", &dir.display().to_string(), 1)
            .replace("@port@", &port.to_string())
            .replace("drainDelay: 2s", &format!("drainDelay: {delay}")),
    )
    .expect("written");
    let child = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", file)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("started");
    let relay = Relay { child, port };
    let ready = format!("http://127.0.0.1:{port}/readyz");
    let up = wait_until(Duration::from_millis(50), async || {
        let answer = reqwest::get(&ready).await;
        answer.is_ok_and(|answer| answer.status().is_success())
    });
    assert!(up.await, "{name} is not ready");
    relay
}

/// Put the flag file in place in one step, with `value` as the value of its flag.
fn write_flags(dir: &Path, value: u8) {
    let next = dir.join("flags.next");
    let flag = format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n");
    std::fs::write(&next, flag).expect("written");
    std::fs::rename(next, dir.join("flags/main.yaml")).expect("renamed");
}

/// An event stream and what was read of it.
struct Events {
    response: reqwest::Response,
    held: String,
    /// The id of the last event.
    last: String,
}

impl Events {
    async fn open(relay: &Relay, last: Option<&str>) -> Self {
        let url = format!("http://127.0.0.1:{}/stream/v1/sse/flag/change", relay.port);
        let request = reqwest::Client::new().get(url).header("X-API-Key", key());
        let request = last
            .into_iter()
            .fold(request, |request, id| request.header("Last-Event-ID", id));
        let response = request.send().await.expect("answered");
        assert!(response.status().is_success(), "{}", response.status());
        Self {
            response,
            held: String::new(),
            last: last.unwrap_or_default().to_owned(),
        }
    }

    /// Read one block and take its id; false once the stream has ended.
    async fn block(&mut self) -> bool {
        loop {
            if let Some(end) = self.held.find("\n\n") {
                let rest = self.held.split_off(end.saturating_add(2));
                let block = std::mem::replace(&mut self.held, rest);
                if let Some(id) = block.lines().find_map(|line| line.strip_prefix("id: ")) {
                    id.clone_into(&mut self.last);
                }
                return true;
            }
            let chunk = within_test_timeout("a block or the end", self.response.chunk())
                .await
                .unwrap();
            let Some(chunk) = chunk.ok().flatten() else {
                return false;
            };
            self.held.push_str(&String::from_utf8_lossy(&chunk));
        }
    }

    /// Read until the id of the last event is `wanted`; the heartbeats do not extend the wait.
    async fn until(&mut self, wanted: impl Fn(&str) -> bool + Send + Sync) {
        let read = async {
            while !wanted(&self.last) {
                assert!(self.block().await, "the stream ended");
            }
        };
        within_test_timeout("the event", read).await.unwrap();
    }
}

async fn socket(relay: &Relay) -> WebSocket {
    let url = format!("ws://127.0.0.1:{}/stream/v1/ws/flag/change", relay.port);
    let mut request = url.into_client_request().expect("a request");
    let value = key().parse().expect("a header");
    request.headers_mut().insert("x-api-key", value);
    let stream = TcpStream::connect(("127.0.0.1", relay.port))
        .await
        .expect("reached");
    let (socket, _) = tokio_tungstenite::client_async(request, LostWrites(stream))
        .await
        .expect("connected");
    socket
}

/// The next text or close of the socket.
async fn message(socket: &mut WebSocket) -> Message {
    let read = async {
        loop {
            let message = socket.next().await.expect("open").expect("a message");
            if message.is_text() || message.is_close() {
                return message;
            }
        }
    };
    within_test_timeout("a message", read).await.unwrap()
}

/// The code of the close frame that ends the socket; a message of a change may come before it.
async fn closed_with(mut socket: WebSocket) -> Option<u16> {
    loop {
        if let Message::Close(frame) = message(&mut socket).await {
            return frame.map(|frame| u16::from(frame.code));
        }
    }
}

#[rstest]
#[tokio::test]
async fn the_clients_of_a_drained_relay_end_on_the_newest_state_of_another() {
    let dir = tempfile::tempdir().expect("a folder");
    for folder in ["flags", "flagsets"] {
        std::fs::create_dir(dir.path().join(folder)).expect("made");
    }
    write_flags(dir.path(), 1);
    std::fs::write(
        dir.path().join("flagsets/a.yaml"),
        format!(
            "name: a\napiKeys: [{}]\nflags:\n  - key: flags/main.yaml\n",
            key()
        ),
    )
    .expect("written");
    let mut first = relay(dir.path(), "first").await;
    let second = relay(dir.path(), "second").await;

    let mut watcher = Events::open(&second, None).await;
    assert!(watcher.block().await && watcher.block().await, "open");
    let mut streams = Vec::new();
    let mut sockets = Vec::new();
    for _ in 0..CLIENTS {
        let mut events = Events::open(&first, None).await;
        assert!(events.block().await && events.block().await, "open");
        streams.push(events);
        sockets.push(socket(&first).await);
    }
    // one change before the stop, so that every client has an id to resume from
    write_flags(dir.path(), 2);
    watcher.until(|id| !id.is_empty()).await;
    let old = watcher.last.clone();
    for events in &mut streams {
        events.until(|id| !id.is_empty()).await;
        assert_eq!(events.last, old, "both relays give the same id");
    }
    for socket in &mut sockets {
        assert!(message(socket).await.is_text(), "the change is told");
    }

    // read while the relay stops: a socket that is not read cannot answer the pings before the close
    let closes: Vec<_> = sockets
        .into_iter()
        .map(|socket| tokio::spawn(closed_with(socket)))
        .collect();

    let pid = first.child.id().to_string();
    let sent = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(sent.expect("kill").success());
    write_flags(dir.path(), 3);
    watcher.until(|id| id != old).await;
    let newest = watcher.last.clone();

    for mut events in streams {
        while events.block().await {}
        let mut again = Events::open(&second, Some(&events.last)).await;
        // the preamble, then the catch-up of a client that is behind
        assert!(again.block().await && again.block().await, "open again");
        again.until(|id| id == newest).await;
    }
    let mut again = Vec::new();
    for close in closes {
        assert_eq!(close.await.expect("read"), Some(1001));
        again.push(socket(&second).await);
    }
    write_flags(dir.path(), 4);
    for socket in &mut again {
        assert!(message(socket).await.is_text(), "the next change is told");
    }
    assert!(first.child.wait().expect("stopped").success());
}

/// With no drain delay the streams end as the listeners stop, and each socket is still told 1001.
#[rstest]
#[tokio::test]
async fn a_connected_socket_is_told_1001_by_a_relay_that_stops_at_once() {
    let dir = tempfile::tempdir().expect("a folder");
    for folder in ["flags", "flagsets"] {
        std::fs::create_dir(dir.path().join(folder)).expect("made");
    }
    write_flags(dir.path(), 1);
    std::fs::write(
        dir.path().join("flagsets/a.yaml"),
        format!(
            "name: a\napiKeys: [{}]\nflags:\n  - key: flags/main.yaml\n",
            key()
        ),
    )
    .expect("written");
    let mut relay = relay_draining(dir.path(), "only", "0s").await;
    let mut sockets = Vec::new();
    for _ in 0..CLIENTS {
        sockets.push(socket(&relay).await);
    }
    let closes: Vec<_> = sockets
        .into_iter()
        .map(|socket| tokio::spawn(closed_with(socket)))
        .collect();
    // reads nothing and so answers no close frame
    let unread = socket(&relay).await;

    let began = std::time::Instant::now();
    let pid = relay.child.id().to_string();
    let sent = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(sent.expect("kill").success());
    for close in closes {
        assert_eq!(close.await.expect("read"), Some(1001));
    }
    assert!(relay.child.wait().expect("stopped").success());
    // the relay kept that socket for the time it gives a client to read its close frame
    let kept = began.elapsed();
    assert!(kept >= Duration::from_millis(500), "{kept:?}");
    drop(unread);
}
