//! The S3 flag source: a [`Source`] over one bucket, on the official AWS SDK.
//!
//! Behaviour of semaphore's `s3store`: paged `ListObjectsV2`, the `ETag` (the size where there is none) as the version stamp, objects over
//! [`MAX_OBJECT_BYTES`] refused with a bounded read. No body is kept: the caller reads an object when its listed version
//! changed, so there is no version to make a `GET` conditional on.
//!
//! Credentials come from the connection's `credentials.type`: `chain` (default: environment, web identity token file
//! such as IRSA, profile, container and instance roles), `static` (secret references), `assumeRole`, `webIdentity`.
//! Timeouts and retries come from the connection (`timeouts.connect` 10 s, `timeouts.request` 30 s, `retry.maxAttempts`
//! 3, `retry.maxBackoff` 20 s) and the SDK's standard retry mode.
//!
//! Tracing: each operation of a flag source pass is one client span, `S3.ListObjectsV2` or `S3.GetObject`, as the Go SDK
//! names it, however many attempts it takes. The start-up check is `S3.HeadBucket`, the root of a trace of its own. No
//! span carries a bucket, key or error text.

mod connection;

use aws_config::SdkConfig;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, future};
use connection::Answered;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::time::SystemTime;

use aws_config::timeout::TimeoutConfig;
use aws_sdk_s3::config::interceptors::{
    BeforeTransmitInterceptorContextRef, FinalizerInterceptorContextRef,
};
use aws_sdk_s3::config::{ConfigBag, Credentials, Intercept, RuntimeComponents};
use aws_sdk_s3::error::{BoxError, ProvideErrorMetadata, SdkError};
use aws_smithy_types::config_bag::{Storable, StoreReplace};
use http::Uri;
use semaffore_config::S3Connection;
use thiserror::Error;

mod hold;

use jiff::Timestamp;
use semaffore_core::{
    Asked, Awaited, BoxFuture, Check, Child, Class, Elapsed, FolderPage, Limit, MAX_OBJECT_BYTES,
    Object, ObjectInfo, PassTrace, Source, SourceError, Target, TimedCall, TlsFault, Version,
};

/// Default connect timeout (semaphore `DefaultConnectTimeout`).
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default request timeout (semaphore `DefaultRequestTimeout`).
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Default attempts of one request (semaphore: 3).
pub const MAX_ATTEMPTS: u32 = 3;
/// Default longest backoff (semaphore: 20 s).
pub const MAX_BACKOFF: Duration = Duration::from_secs(20);
/// The largest page of a listing (semaphore: `MaxPage`).
pub const MAX_PAGE: usize = 1000;

/// Why an S3 source could not be built.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum S3BuildError {
    /// The connection names no bucket.
    #[error("S3 connection `{0}` has no bucket")]
    NoBucket(String),
    /// A secret of the connection cannot be read.
    #[error("S3 connection `{0}`: a secret cannot be read")]
    Secret(String),
    /// A secret reference of the credentials block is in the file and cannot be resolved (the key path, never a value).
    #[error("S3 connection `{connection}`: credentials.{key}: the secret cannot be resolved")]
    SecretUnresolved {
        /// Connection name.
        connection: String,
        /// Key of the credentials block.
        key: &'static str,
    },
    /// `client.retryMode` is neither `standard` nor `adaptive` (semaphore checks it when it builds the client).
    #[error("S3 connection `{0}`: client.retryMode: expected standard or adaptive")]
    RetryMode(String),
    /// The credentials block lacks what its type needs.
    #[error("S3 connection `{0}`: the credentials block is incomplete")]
    Credentials(String),
    /// A setting that this relay does not apply yet.
    #[error("S3 connection `{0}`: caBundleFile is not supported")]
    CaBundle(String),
    /// `retry.maxAttempts` is outside what the client takes.
    #[error("S3 connection `{0}`: retry.maxAttempts is out of range")]
    Attempts(String),
}

/// Request counters, for tests and operators.
#[derive(Debug, Default)]
pub struct S3Stats {
    lists: AtomicU64,
    gets: AtomicU64,
    heads: AtomicU64,
    holds: AtomicU64,
    retries: AtomicU64,
}

impl S3Stats {
    /// `ListObjectsV2` operations (one per page).
    #[must_use]
    pub fn lists(&self) -> u64 {
        self.lists.load(Ordering::Acquire)
    }

    /// `GetObject` operations.
    #[must_use]
    pub fn gets(&self) -> u64 {
        self.gets.load(Ordering::Acquire)
    }

    /// `HeadObject` operations.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(semaffore_s3::S3Stats::default().heads(), 0);
    /// ```
    #[must_use]
    pub fn heads(&self) -> u64 {
        self.heads.load(Ordering::Acquire)
    }

    /// Throttling answers whose `Retry-After` made the relay wait.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(semaffore_s3::S3Stats::default().holds(), 0);
    /// ```
    #[must_use]
    pub fn holds(&self) -> u64 {
        self.holds.load(Ordering::Acquire)
    }

    /// Requests sent again by the SDK after a transient failure. It never goes down.
    #[must_use]
    pub fn retries(&self) -> u64 {
        self.retries.load(Ordering::Acquire)
    }
}

/// Marks an operation whose first attempt has started.
#[derive(Debug)]
struct Attempted;

impl Storable for Attempted {
    type Storer = StoreReplace<Self>;
}

/// Counts the HTTP attempts of the client that follow the first of their operation.
#[derive(Debug)]
struct CountAttempts(Arc<S3Stats>);

impl Intercept for CountAttempts {
    fn name(&self) -> &'static str {
        "CountAttempts"
    }

    fn read_before_attempt(
        &self,
        _context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if cfg.load::<Attempted>().is_some() {
            self.0.retries.fetch_add(1, Ordering::AcqRel);
        } else {
            // the state of an operation stays for all of its attempts
            cfg.interceptor_state().store_put(Attempted);
        }
        Ok(())
    }
}

/// Times each HTTP exchange with the store, as the transport of semaphore's client does.
#[derive(Debug)]
struct TimeCalls {
    pass: Arc<OnceLock<PassTrace>>,
}

/// What one attempt sent and when: the request is gone when the attempt ends.
///
/// The exchange is told when this is dropped, so one that its caller gives up on (a read at the start bound, the wait
/// for a `HeadObject`) is told too, with no status.
#[derive(Debug)]
struct Sent {
    method: String,
    uri: String,
    /// On the clock of the timer.
    at: Duration,
    /// The status of the answer; 0 while there is none.
    status: AtomicU16,
    pass: Arc<OnceLock<PassTrace>>,
}

impl Drop for Sent {
    fn drop(&mut self) {
        let Some(timer) = self.pass.get().and_then(|pass| pass.calls().timer()) else {
            return;
        };
        // the labels are those of the request as it was sent, as semaphore's transport reads them
        let url = self.uri.parse::<Uri>().ok();
        let url = url.as_ref();
        let status = self.status.load(Ordering::Acquire);
        let call = TimedCall::Http {
            method: &self.method,
            status: (status != 0).then_some(status),
            scheme: match url.and_then(Uri::scheme_str) {
                Some("http") => "http",
                _ => "https",
            },
            host: url.and_then(Uri::host).unwrap_or_default(),
            port: url.and_then(Uri::port_u16),
        };
        timer.ran(&call, timer.now().saturating_sub(self.at));
    }
}

impl Storable for Sent {
    type Storer = StoreReplace<Self>;
}

impl Intercept for TimeCalls {
    fn name(&self) -> &'static str {
        "TimeCalls"
    }

    fn read_before_transmit(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        // without a timer no clock is read and nothing is kept
        if let Some(timer) = self.pass.get().and_then(|pass| pass.calls().timer()) {
            cfg.interceptor_state().store_put(Sent {
                method: context.request().method().to_owned(),
                uri: context.request().uri().to_owned(),
                at: timer.now(),
                status: AtomicU16::new(0),
                pass: Arc::clone(&self.pass),
            });
        }
        Ok(())
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if let (Some(sent), Some(answer)) = (cfg.load::<Sent>(), context.response()) {
            sent.status
                .store(answer.status().as_u16(), Ordering::Release);
        }
        // the exchange is over: dropping it tells it, and an attempt that fails before it sends cannot tell it again
        cfg.interceptor_state().unset::<Sent>();
        Ok(())
    }
}

/// The wall clock of the deadlines that are told.
pub type WallTime = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// A listing that the request limit stopped: the pages it got and where the next one starts.
type Partial = (Option<String>, Vec<ObjectInfo>);

/// A bucket as a source.
pub struct S3Source {
    client: aws_sdk_s3::Client,
    bucket: String,
    region: String,
    page_size: usize,
    stats: Arc<S3Stats>,
    limit: Option<Arc<Limit>>,
    // one for the connection: every read, list and head of it waits
    hold: Mutex<hold::Hold>,
    clock: Arc<dyn Elapsed>,
    wall: WallTime,
    partial: Mutex<HashMap<String, Partial>>,
    pass: PassTrace,
    // the handle of `pass`, for the interceptor that the client holds
    timed: Arc<OnceLock<PassTrace>>,
}

impl std::fmt::Debug for S3Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Source")
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

fn timeouts(connection: &S3Connection, attempts: u32) -> TimeoutConfig {
    let timeouts = connection.timeouts.as_ref();
    let connect = timeouts
        .and_then(|t| t.connect)
        .map_or(CONNECT_TIMEOUT, semaffore_config::Duration::get);
    let request = timeouts
        .and_then(|t| t.request)
        .map_or(REQUEST_TIMEOUT, semaffore_config::Duration::get);
    let backoff = connection
        .retry
        .and_then(|r| r.max_backoff)
        .map_or(MAX_BACKOFF, semaffore_config::Duration::get);
    // the whole operation: every attempt and every wait between two attempts
    let operation = request
        .saturating_mul(attempts)
        .saturating_add(backoff.saturating_mul(attempts.saturating_sub(1)));
    TimeoutConfig::builder()
        .connect_timeout(connect)
        .read_timeout(request)
        .operation_attempt_timeout(request)
        .operation_timeout(operation)
        .build()
}

/// `client.retryMode: adaptive`; the other values are refused by [`S3Source::connect`].
fn adaptive(connection: &S3Connection) -> bool {
    connection
        .client
        .get("retryMode")
        .and_then(|v| v.as_str())
        .is_some_and(|mode| mode == "adaptive")
}

/// The entry of one object of a listing.
fn entry_of(content: &aws_sdk_s3::types::Object) -> Option<ObjectInfo> {
    let size = content.size().and_then(|size| u64::try_from(size).ok());
    Some(ObjectInfo {
        key: content.key()?.to_owned(),
        version: version_of(content.e_tag(), size),
        size,
        modified: content.last_modified().and_then(whole_seconds),
    })
}

/// Whole seconds, as every request of S3 can give it (`storekit.WholeSecond`).
fn whole_seconds(at: &aws_sdk_s3::primitives::DateTime) -> Option<SystemTime> {
    let seconds = u64::try_from(at.secs()).ok()?;
    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(seconds))
}

/// End the span of an operation; the status carries no description.
fn end(mut span: Child, ok: bool) {
    if ok {
        span.ok();
    } else {
        span.fail("");
    }
}

const NO_BUCKET: &str = "NoSuchBucket";
/// The code of a bucket that is served from another region.
const PERMANENT_REDIRECT: &str = "PermanentRedirect";

/// The codes of a client error that passes: a throttle (Go `throttleCode`), and a signature that will be good again
/// with renewed credentials or a clock set right (Go `refreshCode`).
const RETRYABLE_CODES: [&str; 7] = [
    "SlowDown",
    "Throttling",
    "ThrottlingException",
    "RequestLimitExceeded",
    "RequestTimeout",
    "ExpiredToken",
    "RequestTimeTooSkewed",
];

type S3Error<E> = SdkError<E, aws_sdk_s3::config::http::HttpResponse>;

/// The longest code and message of a refusal that are told.
const ANSWER_LIMIT: usize = 300;

/// One word of a message of the store, hidden when it can hold an address, a signature, an identity or a key id.
fn shown(word: &str) -> &str {
    let key_id = word
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(looks_like_key_id);
    // `host=name`, `'address',` and `name:9000/bucket` are looked at part by part
    let address = word
        .split([
            '/', '=', '"', '\'', '`', '(', ')', '[', ']', '{', '}', '@', ',', ';', '<', '>',
        ])
        .any(looks_like_address);
    if key_id
        || address
        || ["://", "arn:", "X-Amz-"]
            .iter()
            .any(|mark| word.contains(mark))
    {
        "[hidden]"
    } else {
        word
    }
}

/// Sixteen or more letters of one case and digits. In lower case it takes a digit too, else it is a long word.
fn looks_like_key_id(part: &str) -> bool {
    let only = |letter: fn(&u8) -> bool| part.bytes().all(|b| letter(&b) || b.is_ascii_digit());
    part.len() >= 16
        && (only(u8::is_ascii_uppercase)
            || only(u8::is_ascii_lowercase) && part.bytes().any(|b| b.is_ascii_digit()))
}

/// An IP address, `host:port`, or a dotted host name. The name of a flag set or segments file is none.
fn looks_like_address(part: &str) -> bool {
    let part = part.trim_end_matches('.');
    // a colon that ends a clause; `::` is a part of an address
    let part = part
        .strip_suffix(':')
        .filter(|rest| !rest.ends_with(':'))
        .unwrap_or(part);
    if part.parse::<IpAddr>().is_ok() || part.parse::<SocketAddr>().is_ok() {
        return true;
    }
    match part.rsplit_once(':') {
        Some((host, number)) => number.parse::<u16>().is_ok() && is_name(host),
        None => is_dotted_name(part),
    }
}

/// Letters, digits, `-`, `_` and `.`, with at least one letter.
fn is_name(host: &str) -> bool {
    host.bytes().any(|b| b.is_ascii_alphabetic())
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// A name of two or more labels whose last is a word of two or more letters.
fn is_dotted_name(name: &str) -> bool {
    name.rsplit_once('.').is_some_and(|(rest, last)| {
        is_name(rest)
            && rest.split('.').all(|label| !label.is_empty())
            && last.len() >= 2
            && last.bytes().all(|b| b.is_ascii_alphabetic())
            && !["yaml", "yml", "json", "toml"].contains(&last)
    })
}

/// The code and message of a refusal on one line; the status where the answer has no body.
fn told(code: Option<&str>, message: Option<&str>, status: Option<u16>) -> String {
    let words: Vec<&str> = [code, message]
        .into_iter()
        .flatten()
        .filter(|text| !text.is_empty())
        .collect();
    if words.is_empty() {
        return status.map_or_else(
            || "no answer".to_owned(),
            |status| format!("status {status}"),
        );
    }
    let joined = words.join(": ");
    let clean: Vec<&str> = joined.split_whitespace().map(shown).collect();
    clean.join(" ").chars().take(ANSWER_LIMIT).collect()
}

/// The class of an answer to the start-up check (semaphore `s3store.classOf`): by the code, else by the status.
fn class_of(code: Option<&str>, status: Option<u16>) -> Option<Class> {
    let by_code = code.and_then(|code| match code {
        NO_BUCKET | "NotFound" | PERMANENT_REDIRECT | "MovedPermanently" => Some(Class::NotFound),
        "AccessDenied" | "Forbidden" => Some(Class::Permission),
        "InvalidAccessKeyId"
        | "SignatureDoesNotMatch"
        | "InvalidToken"
        | "ExpiredToken"
        | "AuthorizationHeaderMalformed" => Some(Class::Auth),
        _ => None,
    });
    by_code.or(match status {
        Some(404 | 301) => Some(Class::NotFound),
        Some(403) => Some(Class::Permission),
        Some(401) => Some(Class::Auth),
        Some(_) => Some(Class::Other),
        None => None,
    })
}

/// The class of a request that got no answer, from the errors below it.
fn unanswered(err: &(dyn std::error::Error + 'static), timed_out: bool) -> Class {
    // `source` of an `io::Error` skips the error it holds, and the TLS one of a handshake is held that way
    let causes = std::iter::successors(Some(err), |err| {
        let held = err
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref);
        held.map_or_else(|| err.source(), |held| Some(held))
    });
    let class = causes.into_iter().find_map(|cause| {
        if cause.to_string() == "dns error" {
            return Some(Class::Dns);
        }
        let io = cause.downcast_ref::<std::io::Error>()?;
        match io.kind() {
            std::io::ErrorKind::ConnectionRefused => Some(Class::Refused),
            std::io::ErrorKind::TimedOut => Some(Class::Timeout),
            std::io::ErrorKind::InvalidData => Some(Class::Tls(TlsFault::Other)),
            _ => None,
        }
    });
    class.unwrap_or(if timed_out {
        Class::Timeout
    } else {
        Class::Other
    })
}

fn code_of<E: ProvideErrorMetadata>(err: &S3Error<E>) -> Option<&str> {
    err.as_service_error().and_then(ProvideErrorMetadata::code)
}

/// An error answer (Go `classifyS3`, a 404 aside): a client error, a missing bucket and a permanent redirect (the bucket
/// is in another region, Go `isRedirectError`) are the store's refusal, which is its answer about what was asked;
/// anything else is a failure of the store.
fn answer<E: ProvideErrorMetadata>(err: &S3Error<E>) -> SourceError {
    let code = code_of(err);
    let refused = match status_of(err) {
        _ if matches!(code, Some(NO_BUCKET | PERMANENT_REDIRECT)) => true,
        Some(301 | 308) => true,
        Some(429) => false,
        Some(400..=499) => !code.is_some_and(|code| RETRYABLE_CODES.contains(&code)),
        _ => false,
    };
    if refused {
        SourceError::Denied
    } else {
        kind(err)
    }
}

/// Why a listing failed; a refusal carries the code and message of the answer.
fn listing_error<E: ProvideErrorMetadata>(err: &S3Error<E>) -> SourceError {
    if status_of(err) == Some(404) && code_of(err) != Some(NO_BUCKET) {
        SourceError::failed("bucket not found")
    } else {
        match answer(err) {
            SourceError::Denied => SourceError::ListingDenied {
                answer: told(
                    code_of(err),
                    err.as_service_error()
                        .and_then(ProvideErrorMetadata::message),
                    status_of(err),
                ),
            },
            other => other,
        }
    }
}

/// Whether a time bound ended the request. The read timeout and the attempt timeout have the same length: the first
/// ends as a failed dispatch. A connect timeout (`timeouts.connect`) ends the same way and is told the same way, as
/// semaphore does.
fn timed_out<E, R>(err: &SdkError<E, R>) -> bool {
    match err {
        SdkError::TimeoutError(_) => true,
        SdkError::DispatchFailure(failure) => failure.is_timeout(),
        _ => false,
    }
}

/// The kind of a failure, never its text (it could carry a request id or a host).
fn kind<E, R>(err: &SdkError<E, R>) -> SourceError {
    SourceError::failed(match err {
        _ if timed_out(err) => "timeout",
        SdkError::DispatchFailure(_) => "connect",
        SdkError::ConstructionFailure(_) => "request",
        SdkError::ResponseError(_) => "response",
        _ => "service",
    })
}

fn status_of<E>(err: &SdkError<E, aws_sdk_s3::config::http::HttpResponse>) -> Option<u16> {
    err.raw_response().map(|r| r.status().as_u16())
}

/// `base` without the endpoints of the process environment and the shared files, which semaphore never gives its
/// clients: the service of a client is the one of the region, or `endpoint`.
fn client_config(base: &SdkConfig, endpoint: Option<&str>) -> SdkConfig {
    let mut builder = base.to_builder();
    builder.set_endpoint_url(endpoint.filter(|e| !e.is_empty()).map(str::to_owned));
    builder.set_service_config(None::<NoServiceConfig>);
    builder.set_use_fips(None);
    builder.set_use_dual_stack(None);
    builder.build()
}

/// The type of the absent service configuration.
#[derive(Debug)]
struct NoServiceConfig;

impl aws_types::service_config::LoadServiceConfig for NoServiceConfig {
    fn load_config(&self, _: aws_types::service_config::ServiceConfigKey<'_>) -> Option<String> {
        None
    }
}

/// The web identity provider of the SDK reads its endpoint from the environment and takes no other, so this one
/// asks the token service through a client of this relay's settings.
#[derive(Debug)]
struct WebIdentity {
    sts: aws_sdk_sts::Client,
    role: String,
    token_file: PathBuf,
    session: String,
}

impl WebIdentity {
    async fn assume(&self) -> Result<Credentials, CredentialsError> {
        let token = tokio::fs::read_to_string(&self.token_file)
            .await
            .map_err(CredentialsError::provider_error)?;
        let issued = self
            .sts
            .assume_role_with_web_identity()
            .role_arn(&self.role)
            .role_session_name(&self.session)
            .web_identity_token(token)
            .send()
            .await
            .map_err(CredentialsError::provider_error)?
            .credentials
            .ok_or_else(|| CredentialsError::unhandled("the answer has no credentials"))?;
        let expiry =
            SystemTime::try_from(issued.expiration).map_err(CredentialsError::unhandled)?;
        Ok(Credentials::new(
            issued.access_key_id,
            issued.secret_access_key,
            Some(issued.session_token),
            Some(expiry),
            "semaffore",
        ))
    }
}

impl ProvideCredentials for WebIdentity {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.assume())
    }
}

/// The `ETag` without its quotes. A store that sends none is told apart by the size, as in semaphore's marker
/// (`ETag/size`), so a listing and a read of the same bytes agree.
fn version_of(etag: Option<&str>, size: Option<u64>) -> Version {
    match etag.map(|raw| raw.trim().trim_matches('"')) {
        Some(etag) if !etag.is_empty() => Version::new(etag),
        _ => Version::new(size.map_or_else(String::new, |size| format!("/{size}"))),
    }
}

/// The start-up check of the connection: one `HeadBucket` (semaphore `s3store.Check`).
impl Awaited for S3Source {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            if let Some(asked) = self.waiting() {
                return Check::Failed(Class::Waiting(asked.until), "");
            }
            let span = self.root_span("S3.HeadBucket", "HeadBucket");
            let sent = self.client.head_bucket().bucket(&self.bucket).send().await;
            end(span, sent.is_ok());
            let Err(err) = sent else {
                return Check::Passed;
            };
            // for the hold only: the check tells its own class
            let _told = self.failed(&err, SourceError::failed("check"));
            let class = class_of(code_of(&err), status_of(&err))
                .unwrap_or_else(|| unanswered(&err, timed_out(&err)));
            Check::Failed(class, "")
        })
    }

    fn target(&self) -> Target {
        Target {
            kind: "s3",
            endpoint: format!("s3://{} ({})", self.bucket, self.region),
            dial_bound: Duration::ZERO,
        }
    }
}

impl Source for S3Source {
    fn asked_wait(&self) -> Option<Asked> {
        self.waiting()
    }

    fn request_limit(&self) -> Option<u32> {
        self.limit.as_ref().map(|limit| limit.per_second())
    }

    fn forget_listing(&self, place: &str) {
        self.partial.lock().remove(place);
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.pages(prefix, usize::MAX, &mut Answered::default())
                .await
        })
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(self.head_object(key, false))
    }

    fn head_in_reached<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(self.head_object(key, true))
    }

    fn list_paged<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let mut answered = Answered::default();
            let found = self.pages(prefix, usize::MAX, &mut answered).await;
            (found, answered.paged)
        })
    }

    fn list_bounded<'a>(
        &'a self,
        prefix: &'a str,
        max_keys: usize,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let mut answered = Answered::default();
            let found = self.pages(prefix, max_keys, &mut answered).await;
            (found, answered.paged)
        })
    }

    fn lists_folders(&self) -> bool {
        true
    }

    fn list_folder<'a>(
        &'a self,
        folder: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        Box::pin(self.folder_page(folder, token))
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.held()?;
            self.take()?;
            self.stats.gets.fetch_add(1, Ordering::AcqRel);
            let span = self.span("S3.GetObject", "GetObject");
            let sent = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await;
            // as the Go SDK: every error answer is an error span, and it ends before the body is read
            end(span, sent.is_ok());
            let mut output = match sent {
                Ok(output) => output,
                Err(err) => {
                    return match status_of(&err) {
                        Some(404) if code_of(&err) != Some(NO_BUCKET) => Err(SourceError::NotFound),
                        _ => Err(self.failed(&err, answer(&err))),
                    };
                }
            };
            let reported = output
                .content_length()
                .and_then(|len| u64::try_from(len).ok());
            if reported.is_some_and(|len| len > MAX_OBJECT_BYTES) {
                return Err(SourceError::TooLarge);
            }
            let etag = output.e_tag().map(str::to_owned);
            let modified = output.last_modified().and_then(whole_seconds);
            // the reported length, which is within the limit, is reserved at once: a body that grows chunk by chunk
            // is copied and can hold twice its size
            let reserve = reported.and_then(|len| usize::try_from(len).ok());
            let mut body: Vec<u8> = Vec::with_capacity(reserve.unwrap_or(0));
            while let Some(chunk) = output
                .body
                .try_next()
                .await
                .map_err(|_| SourceError::failed("body"))?
            {
                let total =
                    u64::try_from(body.len().saturating_add(chunk.len())).unwrap_or(u64::MAX);
                if total > MAX_OBJECT_BYTES {
                    return Err(SourceError::TooLarge);
                }
                body.extend_from_slice(&chunk);
            }
            let version = version_of(etag.as_deref(), u64::try_from(body.len()).ok());
            Ok(Object {
                key: key.to_owned(),
                version,
                body,
                modified,
            })
        })
    }
}
