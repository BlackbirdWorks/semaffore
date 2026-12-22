//! A TCP listener on port 0 that stands for a store with a slow or silent connect: it counts the connections it takes.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

/// A listener in front of a store (or in place of one). Dropping it closes the listener and every connection.
///
/// # Examples
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// use std::time::Duration;
/// use semaffore_testhelpers::DelayProxy;
///
/// let proxy = DelayProxy::start(None, Duration::ZERO).await.unwrap();
/// assert_eq!(proxy.accepted(), 0);
/// assert!(proxy.address().ends_with(&proxy.port().to_string()));
/// # });
/// ```
pub struct DelayProxy {
    port: u16,
    accepted: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl DelayProxy {
    /// Takes connections on a port of its own. With a `target`, each connection is held for `delay` and then relayed to
    /// the port of the target (the connect of a slow link: nothing is answered before the delay); with none the
    /// connection is taken and never answered (a store that hangs).
    ///
    /// # Errors
    /// When the listener cannot be bound.
    pub async fn start(target: Option<u16>, delay: Duration) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let accepted = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&accepted);
        let task = tokio::spawn(async move {
            let mut held = tokio::task::JoinSet::new();
            while let Ok((mut client, _)) = listener.accept().await {
                seen.fetch_add(1, Ordering::Relaxed);
                match target {
                    Some(target) => {
                        held.spawn(async move {
                            // the latency of the stood-for link: an input of the test, not a wait of the test
                            tokio::time::sleep(delay).await;
                            if let Ok(mut server) = TcpStream::connect(("127.0.0.1", target)).await
                            {
                                let _ =
                                    tokio::io::copy_bidirectional(&mut client, &mut server).await;
                            }
                        });
                    }
                    None => {
                        held.spawn(async move {
                            let mut sink = [0_u8; 1024];
                            while tokio::io::AsyncReadExt::read(&mut client, &mut sink)
                                .await
                                .is_ok_and(|n| n > 0)
                            {}
                        });
                    }
                }
            }
        });
        Ok(Self {
            port,
            accepted,
            task,
        })
    }

    /// The port of the listener.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// The address a client dials.
    #[must_use]
    pub fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// How many connections the listener has taken.
    #[must_use]
    pub fn accepted(&self) -> u64 {
        self.accepted.load(Ordering::Relaxed)
    }
}

impl Drop for DelayProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}
