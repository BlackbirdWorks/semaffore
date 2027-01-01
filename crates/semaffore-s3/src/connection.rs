//! [`S3Source`]: its connection and its reads.

use super::{
    CountAttempts, MAX_ATTEMPTS, MAX_BACKOFF, MAX_PAGE, S3BuildError, S3Error, S3Source, S3Stats,
    TimeCalls, WallTime, WebIdentity, adaptive, answer, client_config, code_of, end, entry_of,
    hold, listing_error, status_of, timeouts, version_of, whole_seconds,
};
use aws_config::BehaviorVersion;
use aws_config::SdkConfig;
use aws_config::retry::RetryConfig;
use aws_runtime::retries::classifiers::AwsErrorCodeClassifier;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::config::RequestChecksumCalculation;
use aws_sdk_s3::config::ResponseChecksumValidation;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
use jiff::Timestamp;
use parking_lot::Mutex;
use semaffore_config::ChecksumMode;
use semaffore_config::CredentialsKind;
use semaffore_config::S3Connection;
use semaffore_core::Asked;
use semaffore_core::Attr;
use semaffore_core::Child;
use semaffore_core::Elapsed;
use semaffore_core::FolderPage;
use semaffore_core::Limit;
use semaffore_core::Lookup;
use semaffore_core::Monotonic;
use semaffore_core::ObjectInfo;
use semaffore_core::PassTrace;
use semaffore_core::RequestLimit;
use semaffore_core::SourceError;
use semaffore_core::SpanKind;
use semaffore_core::resolve_secret_with;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::Ordering;

/// What the store answered to one call of [`S3Source::pages`].
#[derive(Default)]
pub(super) struct Answered {
    /// A page of the call was answered.
    pub(super) paged: bool,
    /// An answer to this call started a wait. A wait that another request started does not set it.
    pub(super) started_wait: bool,
}

impl S3Source {
    /// The source of an `s3` connection of a relay: its calls are timed under `pass_trace`, and its request limit,
    /// when the connection has one, counts every page of a listing and every read.
    ///
    /// # Errors
    /// [`S3BuildError`] as [`Self::connect`].
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Monotonic, PassTrace};
    /// use semaffore_s3::S3Source;
    /// use semaffore_config::S3Connection;
    ///
    /// # async fn build(connection: &S3Connection) -> Result<(), semaffore_s3::S3BuildError> {
    /// let clock = Arc::new(Monotonic::start());
    /// let (_source, _limit) =
    ///     S3Source::from_connection("one", connection, &PassTrace::default(), &|_| None, clock).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn from_connection(
        name: &str,
        connection: &S3Connection,
        pass_trace: &PassTrace,
        var: &Lookup,
        clock: Arc<dyn Elapsed>,
    ) -> Result<(Arc<Self>, Option<RequestLimit>), S3BuildError> {
        let mut source = Self::connect(name, connection, var)
            .await?
            .with_pass_trace(pass_trace.clone());
        let limit = RequestLimit::configured(name, connection.max_requests_per_second, clock);
        if let Some(limit) = &limit {
            source = source.with_limit(Arc::clone(&limit.limit));
        }
        Ok((Arc::new(source), limit))
    }

    /// The refusals of [`connect`](Self::connect) that need no secret, no file and no network. The start answers with
    /// the first: a check tells them all.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_s3::{S3BuildError, S3Source};
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: s3, region: r, bucket: b, caBundleFile: c, client: {retryMode: legacy}}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::S3(connection)) = bootstrap.connections.get("one") else {
    ///     return Err("no s3 connection".into());
    /// };
    /// let faults = S3Source::faults("one", connection);
    /// assert!(matches!(faults.as_slice(), [_, S3BuildError::RetryMode(_)]));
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

    pub(super) fn attempts(name: &str, connection: &S3Connection) -> Result<u32, S3BuildError> {
        connection
            .retry
            .and_then(|r| r.max_attempts)
            .map_or(Ok(MAX_ATTEMPTS), |n| {
                u32::try_from(n).map_err(|_| S3BuildError::Attempts(name.to_owned()))
            })
    }

    /// The bucket and the attempts of a connection whose settings can be used.
    pub(super) fn settings(
        name: &str,
        connection: &S3Connection,
    ) -> Result<(String, u32), S3BuildError> {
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

    pub(super) async fn secret(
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
    pub(super) async fn provider(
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
    pub(super) fn span(&self, name: &str, method: &'static str) -> Child {
        Self::named(self.pass.current().child(name, SpanKind::Client), method)
    }

    /// The span of a call that belongs to no pass: the start-up check has a trace of its own.
    pub(super) fn root_span(&self, name: &'static str, method: &'static str) -> Child {
        Self::named(self.pass.root_client(name), method)
    }

    fn named(mut span: Child, method: &'static str) -> Child {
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

    pub(super) fn waiting(&self) -> Option<Asked> {
        self.hold.lock().asked(self.clock.elapsed())
    }

    /// Fails while the store's wait runs: nothing is sent.
    pub(super) fn held(&self) -> Result<(), SourceError> {
        self.waiting().map_or(Ok(()), |asked| {
            Err(SourceError::Waiting { until: asked.until })
        })
    }

    /// Keeps the wait that a throttling answer asks for. The request of that answer was sent, so it failed and is not a
    /// wait: only a request that the wait stops is told as one (semaphore `noteOf`: a sent request is `otherFailed`, a
    /// held one `storeHeld`).
    pub(super) fn failed<E: ProvideErrorMetadata>(
        &self,
        err: &S3Error<E>,
        other: SourceError,
    ) -> SourceError {
        // not `other`: a `HeadObject` that was throttled must not be read as a key the store did not describe
        if self.starts_wait(err) {
            answer(err)
        } else {
            other
        }
    }

    /// Whether this answer asks for a wait, which is then kept.
    fn starts_wait<E: ProvideErrorMetadata>(&self, err: &S3Error<E>) -> bool {
        let header = err
            .raw_response()
            .and_then(|answer| answer.headers().get("retry-after"));
        let Some(value) = header.filter(|_| hold::throttles(code_of(err), status_of(err))) else {
            return false;
        };
        let now = (self.wall)();
        let wait = hold::wait_of(value, now);
        self.hold.lock().extend(self.clock.elapsed(), wait, now);
        // a wait of zero holds nothing (zero, a past date, an unreadable value)
        if wait.is_zero() {
            return false;
        }
        self.stats.holds.fetch_add(1, Ordering::AcqRel);
        true
    }

    pub(super) fn take(&self) -> Result<(), SourceError> {
        self.limit.as_ref().map_or(Ok(()), |limit| limit.take())
    }

    /// One named key with one `HeadObject` request (semaphore `s3store.Head` and `polling` `probe`), so a key needs no
    /// right to list the bucket. `reached`: a request of the pass has succeeded on this store.
    pub(super) async fn head_object(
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
                let mut answered = Answered::default();
                let found = self.pages(key, usize::MAX, &mut answered).await;
                let found = match found {
                    Ok(mut found) => {
                        found.retain(|o| o.key == key);
                        Ok(found)
                    }
                    Err(err @ (SourceError::Throttled | SourceError::Waiting { .. })) => Err(err),
                    // a listing that started a wait fails as itself: no read is sent during the wait
                    Err(err) if answered.started_wait => Err(err),
                    Err(_) => Err(SourceError::Unseen { down: true }),
                };
                return (found, answered.paged);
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

    /// The pages of a listing; `answered` is filled in with what the store answered to this call.
    pub(super) async fn pages(
        &self,
        prefix: &str,
        max_keys: usize,
        answered: &mut Answered,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        // a listing the request limit stopped resumes after its last good page (semaphore keeps the same pages)
        let (mut token, mut found) = self.partial.lock().remove(prefix).unwrap_or_default();
        loop {
            self.held()?;
            if let Err(err) = self.take() {
                if matches!(err, SourceError::Throttled) {
                    self.partial
                        .lock()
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
            let page = sent.map_err(|e| {
                answered.started_wait = self.starts_wait(&e);
                if answered.started_wait {
                    answer(&e)
                } else {
                    listing_error(&e)
                }
            })?;
            answered.paged = true;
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

    pub(super) async fn folder_page(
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
