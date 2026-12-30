//! A forwarder between a driver and a relay that keeps what the driver sent.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::stack::RELAY_HOST;

/// The bytes sent to the relay, by connection.
type Sent = Arc<Mutex<BTreeMap<usize, Vec<u8>>>>;

/// It ends with the runtime of its row.
pub(crate) struct Tap {
    /// Its base URL as a driver reaches it.
    pub(crate) url: String,
    sent: Sent,
}

fn keep(sent: &Sent, number: usize, bytes: &[u8]) {
    let mut held = sent.lock().unwrap_or_else(PoisonError::into_inner);
    held.entry(number).or_default().extend_from_slice(bytes);
}

/// Copy `driver` to the relay at `port` and back, keeping the request bytes under `number`.
async fn forward(driver: TcpStream, port: u16, number: usize, sent: Sent) {
    let relay = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut from_driver, mut to_driver) = driver.into_split();
    let (mut from_relay, mut to_relay) = relay.into_split();
    let requests = async move {
        let mut chunk = [0; 4096];
        while let Ok(read @ 1..) = from_driver.read(&mut chunk).await {
            let bytes = &chunk[..read];
            keep(&sent, number, bytes);
            if to_relay.write_all(bytes).await.is_err() {
                break;
            }
        }
    };
    let answers = tokio::io::copy(&mut from_relay, &mut to_driver);
    let ((), _answered) = tokio::join!(requests, answers);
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
        let sent = Sent::default();
        let held = Arc::clone(&sent);
        tokio::spawn(async move {
            let mut number = 0_usize;
            while let Ok((driver, _)) = listener.accept().await {
                number = number.saturating_add(1);
                tokio::spawn(forward(driver, port, number, Arc::clone(&held)));
            }
        });
        Self { url, sent }
    }

    /// Whether a request held `text`.
    pub(crate) fn sent(&self, text: &str) -> bool {
        let held = self.sent.lock().unwrap_or_else(PoisonError::into_inner);
        held.values()
            .any(|bytes| String::from_utf8_lossy(bytes).contains(text))
    }
}
