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
//! names it, however many attempts it takes. It carries no bucket, key or error text.

use aws_config::SdkConfig;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, future};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use std::time::SystemTime;

use aws_config::BehaviorVersion;
use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_runtime::retries::classifiers::AwsErrorCodeClassifier;
use aws_sdk_s3::config::interceptors::{
    BeforeTransmitInterceptorContextRef, FinalizerInterceptorContextRef,
};
use aws_sdk_s3::config::{
    ConfigBag, Credentials, Intercept, Region, RequestChecksumCalculation,
    ResponseChecksumValidation, RuntimeComponents,
};
use aws_sdk_s3::error::{BoxError, ProvideErrorMetadata, SdkError};
use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
use aws_smithy_types::config_bag::{Storable, StoreReplace};
use http::Uri;
use semaffore_config::{ChecksumMode, CredentialsKind, S3Connection};
use thiserror::Error;

mod hold;

use jiff::Timestamp;
use semaffore_core::{
    Asked, Attr, Awaited, BoxFuture, Check, Child, Class, Elapsed, FolderPage, Limit, Lookup,
    MAX_OBJECT_BYTES, Monotonic, Object, ObjectInfo, PassTrace, Source, SourceError, SpanKind,
    Target, TimedCall, TlsFault, Version, resolve_secret_with,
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
    requests: AtomicU64,
    holds: AtomicU64,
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

    /// HTTP requests sent, retries included.
    #[must_use]
    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Acquire)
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

    /// Requests sent again by the SDK after a transient failure.
    #[must_use]
    pub fn retries(&self) -> u64 {
        self.requests().saturating_sub(
            self.lists()
                .saturating_add(self.gets())
                .saturating_add(self.heads()),
        )
    }
}

/// Counts every HTTP attempt of the client.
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
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.0.requests.fetch_add(1, Ordering::AcqRel);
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

impl S3Source {
    /// The refusals of [`connect`](Self::connect) that need no secret, no file and no network. It calls this first,
    /// so whoever asks here gets the start's answer.
    ///
    /// # Errors
    /// [`S3BuildError`] for a setting that cannot be used.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_s3::{S3BuildError, S3Source};
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: s3, region: r, bucket: b, client: {retryMode: legacy}}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::S3(connection)) = bootstrap.connections.get("one") else {
    ///     return Err("no s3 connection".into());
    /// };
    /// let refused = S3Source::rules("one", connection);
    /// assert!(matches!(refused, Err(S3BuildError::RetryMode(_))));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn rules(name: &str, connection: &S3Connection) -> Result<(), S3BuildError> {
        Self::settings(name, connection).map(|_| ())
    }

    /// Every refusal of [`S3Source::rules`], whose answer is the first: a check tells them all.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_s3::S3Source;
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: s3, region: r, bucket: b, caBundleFile: c, client: {retryMode: legacy}}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::S3(connection)) = bootstrap.connections.get("one") else {
    ///     return Err("no s3 connection".into());
    /// };
    /// assert_eq!(S3Source::faults("one", connection).len(), 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn faults(name: &str, connection: &S3Connection) -> Vec<S3BuildError> {
        let mut faults = Vec::new();
        if connection.bucket.as_deref().is_none_or(str::is_empty) {
            faults.push(S3BuildError::NoBucket(name.to_owned()));
        }
        if connection.ca_bundle_file.is_some() {
            faults.push(S3BuildError::CaBundle(name.to_owned()));
        }
        // as `clientsection.go`: unset, null and the empty text are the default
        if let Some(mode) = connection.client.get("retryMode")
            && !mode.is_null()
            && !matches!(mode.as_str(), Some("" | "standard" | "adaptive"))
        {
            faults.push(S3BuildError::RetryMode(name.to_owned()));
        }
        if Self::attempts(name, connection).is_err() {
            faults.push(S3BuildError::Attempts(name.to_owned()));
        }
        if let Some(block) = connection.credentials.as_ref() {
            match block.kind.unwrap_or(CredentialsKind::Chain) {
                CredentialsKind::Static
                    if block.access_key_id.is_none() || block.secret_access_key.is_none() =>
                {
                    faults.push(S3BuildError::Secret(name.to_owned()));
                }
                CredentialsKind::WebIdentity
                    if block.role_arn.is_none() || block.token_file.is_none() =>
                {
                    faults.push(S3BuildError::Credentials(name.to_owned()));
                }
                CredentialsKind::AssumeRole if block.role_arn.is_none() => {
                    faults.push(S3BuildError::Credentials(name.to_owned()));
                }
                CredentialsKind::Chain
                | CredentialsKind::Static
                | CredentialsKind::WebIdentity
                | CredentialsKind::AssumeRole => {}
            }
        }
        faults
    }

    fn attempts(name: &str, connection: &S3Connection) -> Result<u32, S3BuildError> {
        connection
            .retry
            .and_then(|r| r.max_attempts)
            .map_or(Ok(MAX_ATTEMPTS), |n| {
                u32::try_from(n).map_err(|_| S3BuildError::Attempts(name.to_owned()))
            })
    }

    /// The bucket and the attempts of a connection whose settings can be used.
    fn settings(name: &str, connection: &S3Connection) -> Result<(String, u32), S3BuildError> {
        if let Some(fault) = Self::faults(name, connection).into_iter().next() {
            return Err(fault);
        }
        let bucket = connection
            .bucket
            .clone()
            .ok_or_else(|| S3BuildError::NoBucket(name.to_owned()))?;
        Ok((bucket, Self::attempts(name, connection)?))
    }

    /// A source from a bootstrap S3 connection (`name` is the connection name, for errors).
    ///
    /// # Errors
    /// [`S3BuildError`] when the bucket, a secret or the credentials block is not usable.
    pub async fn connect(
        name: &str,
        connection: &S3Connection,
        var: &Lookup,
    ) -> Result<Self, S3BuildError> {
        let (bucket, attempts) = Self::settings(name, connection)?;
        let backoff = connection
            .retry
            .and_then(|r| r.max_backoff)
            .map_or(MAX_BACKOFF, semaffore_config::Duration::get);
        let base = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new(connection.region.clone()))
            .timeout_config(timeouts(connection, attempts))
            .retry_config(
                if adaptive(connection) {
                    RetryConfig::adaptive()
                } else {
                    RetryConfig::standard()
                }
                .with_max_attempts(attempts)
                .with_max_backoff(backoff),
            )
            .load()
            .await;
        let mut builder = aws_sdk_s3::config::Builder::from(&client_config(&base, None))
            .force_path_style(connection.path_style)
            .request_checksum_calculation(match connection.request_checksum_calculation {
                Some(ChecksumMode::WhenRequired) => RequestChecksumCalculation::WhenRequired,
                Some(ChecksumMode::WhenSupported) | None => {
                    RequestChecksumCalculation::WhenSupported
                }
            })
            .response_checksum_validation(match connection.response_checksum_validation {
                Some(ChecksumMode::WhenRequired) => ResponseChecksumValidation::WhenRequired,
                Some(ChecksumMode::WhenSupported) | None => {
                    ResponseChecksumValidation::WhenSupported
                }
            });
        if let Some(endpoint) = connection.endpoint.as_deref().filter(|e| !e.is_empty()) {
            builder = builder.endpoint_url(endpoint);
        }
        if let Some(provider) = Self::provider(name, connection, &base, var).await? {
            builder = builder.credentials_provider(provider);
        }
        let stats = Arc::new(S3Stats::default());
        let timed = Arc::new(OnceLock::new());
        let config = builder
            .interceptor(CountAttempts(Arc::clone(&stats)))
            .interceptor(TimeCalls {
                pass: Arc::clone(&timed),
            })
            .build();
        Ok(Self {
            client: aws_sdk_s3::Client::from_conf(config),
            bucket,
            region: connection.region.clone(),
            page_size: MAX_PAGE,
            stats,
            limit: None,
            hold: Mutex::new(hold::Hold::default()),
            clock: Arc::new(Monotonic::start()),
            wall: Arc::new(Timestamp::now),
            partial: Mutex::new(HashMap::new()),
            pass: PassTrace::default(),
            timed,
        })
    }

    async fn secret(
        name: &str,
        key: &'static str,
        secret: Option<&semaffore_config::Secret>,
        var: &Lookup,
    ) -> Result<Option<String>, S3BuildError> {
        resolve_secret_with(secret, var)
            .await
            .map_err(|_| S3BuildError::SecretUnresolved {
                connection: name.to_owned(),
                key,
            })
    }

    /// The provider the credentials block names; `None` keeps the default chain.
    async fn provider(
        name: &str,
        connection: &S3Connection,
        base: &SdkConfig,
        var: &Lookup,
    ) -> Result<Option<aws_sdk_s3::config::SharedCredentialsProvider>, S3BuildError> {
        let incomplete = || S3BuildError::Credentials(name.to_owned());
        let Some(block) = connection.credentials.as_ref() else {
            return Ok(None);
        };
        match block.kind.unwrap_or(CredentialsKind::Chain) {
            CredentialsKind::Chain => Ok(None),
            CredentialsKind::Static => {
                let key =
                    Self::secret(name, "accessKeyId", block.access_key_id.as_ref(), var).await?;
                let secret = Self::secret(
                    name,
                    "secretAccessKey",
                    block.secret_access_key.as_ref(),
                    var,
                )
                .await?;
                let (Some(key), Some(secret)) = (key, secret) else {
                    return Err(S3BuildError::Secret(name.to_owned()));
                };
                let token =
                    Self::secret(name, "sessionToken", block.session_token.as_ref(), var).await?;
                Ok(Some(aws_sdk_s3::config::SharedCredentialsProvider::new(
                    Credentials::new(key, secret, token, None, "semaffore"),
                )))
            }
            CredentialsKind::WebIdentity => {
                let role = block.role_arn.clone().ok_or_else(incomplete)?;
                let file = block.token_file.clone().ok_or_else(incomplete)?;
                let session = block
                    .session_name
                    .clone()
                    .unwrap_or_else(|| "semaffore".to_owned());
                let config = client_config(base, block.sts_endpoint.as_deref());
                // as the Go provider: the token service may not yet know the key that signed a new token
                let config = aws_sdk_sts::config::Builder::from(&config)
                    .retry_classifier(
                        AwsErrorCodeClassifier::<AssumeRoleWithWebIdentityError>::builder()
                            .transient_errors(vec!["InvalidIdentityToken"])
                            .build(),
                    )
                    .build();
                Ok(Some(aws_sdk_s3::config::SharedCredentialsProvider::new(
                    WebIdentity {
                        sts: aws_sdk_sts::Client::from_conf(config),
                        role,
                        token_file: file.into(),
                        session,
                    },
                )))
            }
            CredentialsKind::AssumeRole => {
                let role = block.role_arn.clone().ok_or_else(incomplete)?;
                let mut assume = aws_config::sts::AssumeRoleProvider::builder(role)
                    .session_name(
                        block
                            .session_name
                            .clone()
                            .unwrap_or_else(|| "semaffore".to_owned()),
                    )
                    .configure(&client_config(base, block.sts_endpoint.as_deref()));
                if let Some(id) =
                    Self::secret(name, "externalId", block.external_id.as_ref(), var).await?
                {
                    assume = assume.external_id(id);
                }
                Ok(Some(aws_sdk_s3::config::SharedCredentialsProvider::new(
                    assume.build().await,
                )))
            }
        }
    }

    /// The same source with a smaller page (one to [`MAX_PAGE`] keys), to make a listing paginate.
    #[must_use]
    pub fn with_page_size(mut self, size: usize) -> Self {
        self.page_size = size.clamp(1, MAX_PAGE);
        self
    }

    /// The same source behind a request limit: one request of the limit per page of a listing and per read.
    #[must_use]
    pub fn with_limit(mut self, limit: Arc<Limit>) -> Self {
        self.limit = Some(limit);
        self
    }

    /// The same source with its client spans under the flag source pass that `pass` follows.
    #[must_use]
    pub fn with_pass_trace(mut self, pass: PassTrace) -> Self {
        let _ = self.timed.set(pass.clone());
        self.pass = pass;
        self
    }

    /// The client span of one operation, with the name and attributes of the AWS SDK for Go.
    fn span(&self, name: &str, method: &'static str) -> Child {
        let mut span = self.pass.current().child(name, SpanKind::Client);
        span.set_with("rpc.system", || Attr::Str("aws-api".to_owned()));
        span.set_with("rpc.service", || Attr::Str("S3".to_owned()));
        span.set_with("rpc.method", || Attr::Str(method.to_owned()));
        span
    }

    /// The clocks of the wait that the store asks for: the deadline is kept on `clock` and told on `wall`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::Monotonic;
    /// use semaffore_s3::S3Source;
    ///
    /// fn timed(source: S3Source) -> S3Source {
    ///     source.with_clocks(Arc::new(Monotonic::start()), Arc::new(jiff::Timestamp::now))
    /// }
    /// ```
    #[must_use]
    pub fn with_clocks(mut self, clock: Arc<dyn Elapsed>, wall: WallTime) -> Self {
        (self.clock, self.wall) = (clock, wall);
        self
    }

    fn waiting(&self) -> Option<Asked> {
        let left = self
            .hold
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .left(self.clock.elapsed())?;
        Some(Asked {
            left,
            until: hold::until((self.wall)(), left),
        })
    }

    /// Fails while the store's wait runs: nothing is sent.
    fn held(&self) -> Result<(), SourceError> {
        self.waiting().map_or(Ok(()), |asked| {
            Err(SourceError::Waiting { until: asked.until })
        })
    }

    /// Keeps the wait that a throttling answer asks for; the failure is then told as that wait.
    fn failed<E: ProvideErrorMetadata>(&self, err: &S3Error<E>, other: SourceError) -> SourceError {
        let header = err
            .raw_response()
            .and_then(|answer| answer.headers().get("retry-after"));
        let Some(value) = header.filter(|_| hold::throttles(code_of(err), status_of(err))) else {
            return other;
        };
        self.hold
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(self.clock.elapsed(), hold::wait_of(value, (self.wall)()));
        self.stats.holds.fetch_add(1, Ordering::AcqRel);
        self.held().err().unwrap_or(other)
    }

    fn take(&self) -> Result<(), SourceError> {
        self.limit.as_ref().map_or(Ok(()), |limit| limit.take())
    }

    /// One named key with one `HeadObject` request (semaphore `s3store.Head` and `polling` `probe`), so a key needs no
    /// right to list the bucket. `reached`: a request of the pass has succeeded on this store.
    async fn head_object(
        &self,
        key: &str,
        reached: bool,
    ) -> (Result<Vec<ObjectInfo>, SourceError>, bool) {
        if let Err(err) = self.held().and_then(|()| self.take()) {
            return (Err(err), false);
        }
        self.stats.heads.fetch_add(1, Ordering::AcqRel);
        let span = self.span("S3.HeadObject", "HeadObject");
        let sent = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await;
        end(span, sent.is_ok());
        let info = match sent {
            Ok(output) => {
                let size = output
                    .content_length()
                    .and_then(|len| u64::try_from(len).ok());
                ObjectInfo {
                    key: key.to_owned(),
                    version: version_of(output.e_tag(), size),
                    size,
                    modified: output.last_modified().and_then(whole_seconds),
                }
            }
            Err(err) if status_of(&err) == Some(404) && reached => return (Ok(Vec::new()), false),
            // an answer to a HEAD has no body, so a missing bucket looks like a missing key: a list of the key tells
            // them apart (semaphore `confirmAbsent`)
            Err(err) if status_of(&err) == Some(404) => {
                let mut paged = false;
                let found = self.pages(key, usize::MAX, &mut paged).await;
                let found = match found {
                    Ok(mut found) => {
                        found.retain(|o| o.key == key);
                        Ok(found)
                    }
                    Err(err @ (SourceError::Throttled | SourceError::Waiting { .. })) => Err(err),
                    Err(_) => Err(SourceError::Unseen { down: true }),
                };
                return (found, paged);
            }
            // the object is read next, and that read says why the store does not give it (semaphore `probe`)
            Err(err) => {
                return (
                    Err(self.failed(&err, SourceError::Unseen { down: false })),
                    false,
                );
            }
        };
        (Ok(vec![info]), false)
    }

    /// The pages of a listing; `paged` is set once a page of this call was answered.
    async fn pages(
        &self,
        prefix: &str,
        max_keys: usize,
        paged: &mut bool,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        // a listing the request limit stopped resumes after its last good page (semaphore keeps the same pages)
        let (mut token, mut found) = self
            .partial
            .lock()
            .map_err(|_| SourceError::failed("cache"))?
            .remove(prefix)
            .unwrap_or_default();
        loop {
            self.held()?;
            if let Err(err) = self.take() {
                if matches!(err, SourceError::Throttled) {
                    self.partial
                        .lock()
                        .map_err(|_| SourceError::failed("cache"))?
                        .insert(prefix.to_owned(), (token, found));
                }
                return Err(err);
            }
            self.stats.lists.fetch_add(1, Ordering::AcqRel);
            let span = self.span("S3.ListObjectsV2", "ListObjectsV2");
            let sent = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                .max_keys(i32::try_from(self.page_size).unwrap_or(1000))
                .set_continuation_token(token.clone())
                .send()
                .await;
            end(span, sent.is_ok());
            let page = sent.map_err(|e| self.failed(&e, listing_error(&e)))?;
            *paged = true;
            found.extend(page.contents().iter().filter_map(entry_of));
            if found.len() > max_keys {
                break;
            }
            match page.next_continuation_token() {
                Some(next) if token.as_deref() != Some(next) => token = Some(next.to_owned()),
                _ => break,
            }
        }
        found.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(found)
    }

    async fn folder_page(
        &self,
        folder: &str,
        token: Option<&str>,
    ) -> Result<FolderPage, SourceError> {
        self.held()?;
        self.take()?;
        self.stats.lists.fetch_add(1, Ordering::AcqRel);
        let span = self.span("S3.ListObjectsV2", "ListObjectsV2");
        let sent = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(folder)
            .delimiter("/")
            .max_keys(i32::try_from(self.page_size).unwrap_or(1000))
            .set_continuation_token(token.map(str::to_owned))
            .send()
            .await;
        end(span, sent.is_ok());
        let page = sent.map_err(|e| self.failed(&e, listing_error(&e)))?;
        Ok(FolderPage {
            entries: page.contents().iter().filter_map(entry_of).collect(),
            next: page
                .next_continuation_token()
                .filter(|next| token != Some(*next))
                .map(str::to_owned),
        })
    }

    /// The request counters.
    #[must_use]
    pub fn stats(&self) -> Arc<S3Stats> {
        Arc::clone(&self.stats)
    }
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
        .any(|part| {
            part.len() >= 16
                && part
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        });
    if key_id
        || ["://", "arn:", "X-Amz-"]
            .iter()
            .any(|mark| word.contains(mark))
    {
        "[hidden]"
    } else {
        word
    }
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
    let causes = std::iter::successors(Some(err), |err| err.source());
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

/// The kind of a failure, never its text (it could carry a request id or a host).
fn kind<E, R>(err: &SdkError<E, R>) -> SourceError {
    SourceError::failed(match err {
        SdkError::TimeoutError(_) => "timeout",
        // the read timeout and the attempt timeout have the same length: the first ends as a failed dispatch. A connect
        // timeout (`timeouts.connect`) ends the same way and is told the same way, as semaphore does
        SdkError::DispatchFailure(failure) if failure.is_timeout() => "timeout",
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
            let span = self.span("S3.HeadBucket", "HeadBucket");
            let sent = self.client.head_bucket().bucket(&self.bucket).send().await;
            end(span, sent.is_ok());
            let Err(err) = sent else {
                return Check::Passed;
            };
            // for the hold only: the check tells its own class
            let _told = self.failed(&err, SourceError::failed("check"));
            let class = class_of(code_of(&err), status_of(&err))
                .unwrap_or_else(|| unanswered(&err, matches!(err, SdkError::TimeoutError(_))));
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
        // a poisoned lock fails the next listing, which tells it
        if let Ok(mut partial) = self.partial.lock() {
            partial.remove(place);
        }
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move { self.pages(prefix, usize::MAX, &mut false).await })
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
            let mut paged = false;
            let found = self.pages(prefix, usize::MAX, &mut paged).await;
            (found, paged)
        })
    }

    fn list_bounded<'a>(
        &'a self,
        prefix: &'a str,
        max_keys: usize,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let mut paged = false;
            let found = self.pages(prefix, max_keys, &mut paged).await;
            (found, paged)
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
