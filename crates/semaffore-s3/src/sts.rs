//! The token service of the `assumeRole` and `webIdentity` blocks (semaphore `assumeRole` and `stsEndpoint`).

use std::path::PathBuf;
use std::time::SystemTime;

use aws_config::SdkConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, future};

/// `base` without the endpoints of the process environment and the shared files, which semaphore never gives its
/// clients: the token service is the one of the region, or `endpoint`.
pub(crate) fn config(base: &SdkConfig, endpoint: Option<&str>) -> SdkConfig {
    let mut builder = base.to_builder();
    builder.set_endpoint_url(endpoint.filter(|e| !e.is_empty()).map(str::to_owned));
    builder.set_service_config(None::<NoServiceConfig>);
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
pub(crate) struct WebIdentity {
    pub(crate) sts: aws_sdk_sts::Client,
    pub(crate) role: String,
    pub(crate) token_file: PathBuf,
    pub(crate) session: String,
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
