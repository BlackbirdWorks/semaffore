//! The body of an HTTP answer, read with a bound and decoded into the type the test names.

use serde::de::DeserializeOwned;

/// The largest body a test reads.
const LIMIT: usize = 1 << 20;

/// Decode the JSON body of `response` into `T`; none when it cannot be read, is over 1 MiB or is not a `T`.
pub async fn read_json<T: DeserializeOwned>(mut response: reqwest::Response) -> Option<T> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if body.len().saturating_add(chunk.len()) > LIMIT {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).ok()
}
