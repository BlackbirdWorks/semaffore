//! The client of a provider driver: the `/v1` contract of BlackbirdWorks/ofrep-providers (`docs/driver.md`).

use std::fmt;

use reqwest::StatusCode;
use semaffore_testhelpers::test_timeout;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// One SDK and provider instance to create.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Create {
    /// The kind name of the driver contract.
    pub(crate) kind: &'static str,
    /// The relay as the container reaches it.
    pub(crate) relay_url: String,
    /// The key of a flag set; a client of a public flag set has none.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub(crate) api_key: String,
    /// The static context of a web SDK.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) context: Option<Value>,
    /// What the SDK is set up with.
    pub(crate) options: Options,
}

impl fmt::Debug for Create {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Create")
            .field("kind", &self.kind)
            .field("relay_url", &self.relay_url)
            .field("api_key", &"[redacted]")
            .field("context", &self.context)
            .field("options", &self.options)
            .finish()
    }
}

/// The options of an SDK; each kind has only some of them.
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Options {
    /// How often the SDK reads the flags.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) poll_interval_ms: Option<u32>,
    /// The cache mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cache: Option<&'static str>,
    /// The SDK follows the change stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) stream: Option<bool>,
    /// No usage events are sent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) disable_data_collection: Option<bool>,
}

/// The type an SDK is asked to evaluate.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Type {
    /// A boolean.
    Boolean,
    /// A string.
    String,
    /// An integer.
    Integer,
    /// A float.
    Float,
    /// An object or an array.
    Object,
}

/// One evaluation.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Evaluate<'a> {
    /// The flag asked for.
    pub(crate) flag_key: &'a str,
    /// The type it is asked as.
    #[serde(rename = "type")]
    pub(crate) kind: Type,
    /// The default handed to the SDK.
    pub(crate) default: Value,
    /// A web SDK has a static context and takes none here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) context: Option<&'a Value>,
}

/// The evaluation details of the SDK; what it leaves empty is left out.
#[derive(Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Details {
    /// The value.
    pub(crate) value: Value,
    /// The variant.
    pub(crate) variant: String,
    /// The reason.
    pub(crate) reason: String,
    /// The error code.
    pub(crate) error_code: String,
    /// The words of the error.
    pub(crate) error_message: String,
    /// The metadata of the flag.
    pub(crate) flag_metadata: Map<String, Value>,
}

/// The SDK's own error of a provider that could not get ready.
#[derive(Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct SdkError {
    /// The error code.
    pub(crate) code: String,
    /// The words of the error.
    pub(crate) message: String,
    /// The class of the error.
    pub(crate) class: String,
}

#[derive(Debug, Deserialize)]
struct Refusal {
    error: SdkError,
}

/// A provider event.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Event {
    /// Its number, from 1.
    pub(crate) n: u64,
    /// Its type.
    #[serde(rename = "type")]
    pub(crate) kind: String,
    /// The flag keys the SDK names, when it names any.
    pub(crate) flags_changed: Vec<String>,
}

/// The events after a number.
#[derive(Debug, Deserialize)]
pub(crate) struct Events {
    /// In order.
    pub(crate) events: Vec<Event>,
    /// The number of the last one.
    pub(crate) last: u64,
}

/// `request` with `body` as its JSON.
fn with_json(request: reqwest::RequestBuilder, body: &impl Serialize) -> reqwest::RequestBuilder {
    request
        .header("content-type", "application/json")
        .body(serde_json::to_vec(body).unwrap())
}

/// One instance in a driver container.
pub(crate) struct Client {
    http: reqwest::Client,
    url: String,
}

/// The body of an answer with status 200, else a panic with the answer.
async fn read<T: DeserializeOwned>(response: reqwest::Response) -> T {
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("{error}: {body}"))
}

impl Client {
    /// The instance `id` of the driver at `driver`, which is not created yet.
    pub(crate) fn new(driver: &str, id: &str) -> Self {
        Self {
            // a driver closes a connection that was idle for a few seconds (Node does), and a request sent on it at
            // that moment fails: no connection is kept for a next request
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(0)
                .timeout(test_timeout())
                .build()
                .unwrap(),
            url: format!("{driver}/v1/clients/{id}"),
        }
    }

    /// Create the instance; the SDK's error when its provider cannot get ready.
    pub(crate) async fn create(&self, create: &Create) -> Result<(), SdkError> {
        let response = with_json(self.http.put(&self.url), create)
            .send()
            .await
            .unwrap();
        if response.status() == StatusCode::UNPROCESSABLE_ENTITY {
            let body = response.text().await.unwrap();
            return Err(serde_json::from_str::<Refusal>(&body).unwrap().error);
        }
        let status = response.status();
        let body = response.text().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{create:?}: {body}");
        Ok(())
    }

    /// The evaluation details of the SDK.
    pub(crate) async fn evaluate(&self, evaluate: &Evaluate<'_>) -> Details {
        let url = format!("{}/evaluate", self.url);
        read(
            with_json(self.http.post(url), evaluate)
                .send()
                .await
                .unwrap(),
        )
        .await
    }

    /// Change the static context of a web SDK.
    pub(crate) async fn set_context(&self, context: &Value) {
        #[derive(Serialize)]
        struct Body<'a> {
            context: &'a Value,
        }
        let url = format!("{}/context", self.url);
        let sent = with_json(self.http.put(url), &Body { context })
            .send()
            .await;
        let response = sent.unwrap();
        let status = response.status();
        let body = response.text().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{context}: {body}");
    }

    /// The events after number `after`; the driver waits up to `wait_ms` for the first.
    pub(crate) async fn events(&self, after: u64, wait_ms: u32) -> Events {
        let url = format!("{}/events?after={after}&waitMs={wait_ms}", self.url);
        read(self.http.get(url).send().await.unwrap()).await
    }

    /// Shut the instance down.
    pub(crate) async fn close(self) {
        let response = self.http.delete(&self.url).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }
}
