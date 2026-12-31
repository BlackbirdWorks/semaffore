//! An HTTP pass-through in front of an S3 compatible store that can hold, or refuse, the requests for one object. A held
//! request waits until the test lets it go: there is no time in it.

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::net::TcpListener;
use tokio::sync::watch;

/// What the proxy does with a request whose path and query contain the marker; every other request is passed on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Nothing is done: every request is passed on. The held requests go on.
    None,
    /// Held until the fault changes.
    Hang(&'static str),
    /// Answered 403 `AccessDenied`.
    Refuse(&'static str),
    /// Answered 500: a failure of the store that a retry may fix.
    Fail(&'static str),
    /// A `HEAD` request is answered 500, every other request is passed on: an object that is read and not described.
    FailHead(&'static str),
    /// Answered 503 `SlowDown` with `Retry-After: 3600`: a throttling store that asks for a wait.
    Throttle(&'static str),
}

/// The proxy. Dropping it closes the listener; held requests are never answered.
///
/// # Examples
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// use semaffore_testhelpers::{Fault, StoreProxy};
///
/// let proxy = StoreProxy::start(1).await.unwrap();
/// proxy.set(Fault::Hang("/bucket/key"));
/// assert!(proxy.port() > 0);
/// # });
/// ```
pub struct StoreProxy {
    port: u16,
    fault: watch::Sender<Fault>,
    task: tokio::task::JoinHandle<()>,
    seen: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone)]
struct Inner {
    store: String,
    client: reqwest::Client,
    fault: watch::Sender<Fault>,
    seen: Arc<Mutex<Vec<String>>>,
}

impl StoreProxy {
    /// Passes the requests on a port of its own to the store on `target`.
    ///
    /// # Errors
    /// When the listener cannot be bound.
    pub async fn start(target: u16) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let fault = watch::channel(Fault::None).0;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let inner = Inner {
            seen: Arc::clone(&seen),
            store: format!("http://127.0.0.1:{target}"),
            client: reqwest::Client::new(),
            fault: fault.clone(),
        };
        let app = axum::Router::new().fallback(pass).with_state(inner);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self {
            port,
            fault,
            task,
            seen,
        })
    }

    /// The port of the listener.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// The requests since the last call, each as its method, a space and its path and query.
    #[must_use]
    pub fn take_requests(&self) -> Vec<String> {
        std::mem::take(&mut self.seen.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The fault of the requests from now on; the held ones are looked at again.
    pub fn set(&self, fault: Fault) {
        self.fault.send_replace(fault);
    }
}

impl Drop for StoreProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn answer(status: StatusCode, body: impl Into<Body>) -> Response {
    let mut response = Response::new(body.into());
    *response.status_mut() = status;
    response
}

async fn pass(State(inner): State<Inner>, request: Request) -> Response {
    let (head, body) = request.into_parts();
    let path = head
        .uri
        .path_and_query()
        .map_or("/", |path| path.as_str())
        .to_owned();
    inner
        .seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(format!("{} {path}", head.method));
    let mut fault = inner.fault.subscribe();
    let hangs = |fault: &Fault| matches!(fault, Fault::Hang(marker) if path.contains(marker));
    if fault.wait_for(|now| !hangs(now)).await.is_err() {
        return answer(StatusCode::BAD_GATEWAY, Body::empty());
    }
    if head.method == Method::HEAD
        && matches!(&*fault.borrow(), Fault::FailHead(marker) if path.contains(marker))
    {
        return answer(StatusCode::INTERNAL_SERVER_ERROR, Body::empty());
    }
    let answered = faulted(&fault.borrow(), &path);
    if let Some(answered) = answered {
        return answered;
    }
    let Ok(body) = axum::body::to_bytes(body, usize::MAX).await else {
        return answer(StatusCode::BAD_GATEWAY, Body::empty());
    };
    let sent = inner
        .client
        .request(head.method, format!("{}{path}", inner.store))
        .headers(head.headers)
        .body(body)
        .send()
        .await;
    let Ok(sent) = sent else {
        return answer(StatusCode::BAD_GATEWAY, Body::empty());
    };
    let status = sent.status();
    let mut headers = sent.headers().clone();
    headers.remove(header::TRANSFER_ENCODING);
    headers.remove(header::CONNECTION);
    let Ok(body) = sent.bytes().await else {
        return answer(StatusCode::BAD_GATEWAY, Body::empty());
    };
    let mut response = answer(status, body);
    *response.headers_mut() = headers;
    response
}

/// The answer of a fault that answers in the store's place.
fn faulted(fault: &Fault, path: &str) -> Option<Response> {
    match *fault {
        Fault::Fail(marker) if path.contains(marker) => {
            Some(answer(StatusCode::INTERNAL_SERVER_ERROR, Body::empty()))
        }
        Fault::Throttle(marker) if path.contains(marker) => Some(throttled()),
        Fault::Refuse(marker) if path.contains(marker) => Some(answer(
            StatusCode::FORBIDDEN,
            "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
        )),
        Fault::None
        | Fault::Hang(_)
        | Fault::Fail(_)
        | Fault::Throttle(_)
        | Fault::Refuse(_)
        | Fault::FailHead(_) => None,
    }
}

/// 503 `SlowDown` that asks for an hour.
fn throttled() -> Response {
    let mut throttled = answer(
        StatusCode::SERVICE_UNAVAILABLE,
        "<Error><Code>SlowDown</Code><Message>Slow Down</Message></Error>",
    );
    let wait = HeaderValue::from_static("3600");
    throttled.headers_mut().insert(header::RETRY_AFTER, wait);
    throttled
}
