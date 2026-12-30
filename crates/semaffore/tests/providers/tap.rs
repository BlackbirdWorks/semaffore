//! A forwarder between a driver and a relay that keeps what the driver sent and what it was answered. It can move the
//! driver to another relay, as a load balancer does.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::stack::RELAY_HOST;

const END_OF_HEADERS: &str = "\r\n\r\n";

/// An answer with an `ETag`, as the driver got it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Answered {
    /// The port of the relay that gave it.
    pub(crate) port: u16,
    pub(crate) status: u16,
    pub(crate) tag: String,
}

#[derive(Default)]
struct Seen {
    /// The bytes sent to the relay, by connection.
    sent: BTreeMap<usize, Vec<u8>>,
    answers: Vec<Answered>,
}

type Held = Arc<Mutex<Seen>>;

/// It ends with the runtime of its row.
pub(crate) struct Tap {
    /// Its base URL as a driver reaches it.
    pub(crate) url: String,
    seen: Held,
    /// The port of the relay; a change ends every connection.
    port: watch::Sender<u16>,
}

fn keep(seen: &Held, number: usize, bytes: &[u8]) {
    let mut held = seen.lock().unwrap_or_else(PoisonError::into_inner);
    held.sent
        .entry(number)
        .or_default()
        .extend_from_slice(bytes);
}

/// The answer of a header block, when it has an `ETag`.
fn answered(port: u16, head: &str) -> Option<Answered> {
    let mut lines = head.lines();
    let status = lines.next()?.split(' ').next()?.parse().ok()?;
    let tag = lines
        .filter_map(|line| line.split_once(": "))
        .find(|(name, _)| name.eq_ignore_ascii_case("etag"))?
        .1
        .to_owned();
    Some(Answered { port, status, tag })
}

/// Take every whole header block out of `unread` and keep its answer.
fn note(seen: &Held, port: u16, unread: &mut String) {
    while let Some((_, from)) = unread.split_once("HTTP/1.1 ") {
        let Some((block, rest)) = from.split_once(END_OF_HEADERS) else {
            break;
        };
        if let Some(answer) = answered(port, block) {
            let mut held = seen.lock().unwrap_or_else(PoisonError::into_inner);
            held.answers.push(answer);
        }
        *unread = rest.to_owned();
    }
}

async fn requests(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, number: usize, seen: Held) {
    let mut chunk = [0; 4096];
    while let Ok(read @ 1..) = from.read(&mut chunk).await {
        let bytes = &chunk[..read];
        keep(&seen, number, bytes);
        if to.write_all(bytes).await.is_err() {
            break;
        }
    }
}

/// An answer is noted before the driver has it.
async fn answers(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, port: u16, seen: Held) {
    let mut chunk = [0; 4096];
    let mut unread = String::new();
    while let Ok(read @ 1..) = from.read(&mut chunk).await {
        let bytes = &chunk[..read];
        unread.push_str(&String::from_utf8_lossy(bytes));
        note(&seen, port, &mut unread);
        if to.write_all(bytes).await.is_err() {
            break;
        }
    }
}

/// Copy `driver` to the relay and back until one side ends or the driver is moved.
async fn forward(driver: TcpStream, mut port: watch::Receiver<u16>, number: usize, seen: Held) {
    let target = *port.borrow_and_update();
    // a stopped relay: the driver sees its connection close
    let Ok(relay) = TcpStream::connect(("127.0.0.1", target)).await else {
        return;
    };
    let (from_driver, to_driver) = driver.into_split();
    let (from_relay, to_relay) = relay.into_split();
    let copy = async {
        tokio::join!(
            requests(from_driver, to_relay, number, Arc::clone(&seen)),
            answers(from_relay, to_driver, target, seen),
        )
    };
    tokio::select! {
        _ = copy => {}
        _ = port.changed() => {}
    }
}

impl Tap {
    /// Forward to the relay on `port` of loopback.
    pub(crate) async fn start(port: u16) -> Self {
        // every address: a container reaches this machine through the address of its gateway
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let url = format!(
            "http://{RELAY_HOST}:{}",
            listener.local_addr().unwrap().port()
        );
        let seen = Held::default();
        let held = Arc::clone(&seen);
        let (port, target) = watch::channel(port);
        tokio::spawn(async move {
            let mut number = 0_usize;
            while let Ok((driver, _)) = listener.accept().await {
                number = number.saturating_add(1);
                tokio::spawn(forward(driver, target.clone(), number, Arc::clone(&held)));
            }
        });
        Self { url, seen, port }
    }

    /// Move the driver to the relay on `port`.
    pub(crate) fn move_to(&self, port: u16) {
        self.port.send_replace(port);
    }

    /// Whether a request held `text`.
    pub(crate) fn sent(&self, text: &str) -> bool {
        let held = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        held.sent
            .values()
            .any(|bytes| String::from_utf8_lossy(bytes).contains(text))
    }

    /// The answers with an `ETag`, after the first `skip`.
    pub(crate) fn answers_after(&self, skip: usize) -> Vec<Answered> {
        let held = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        held.answers.iter().skip(skip).cloned().collect()
    }

    /// How many answers with an `ETag` there were.
    pub(crate) fn answered(&self) -> usize {
        let held = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        held.answers.len()
    }
}
