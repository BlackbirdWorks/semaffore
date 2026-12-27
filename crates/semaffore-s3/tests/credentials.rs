//! The connection key `credentials`: who signs the requests of the S3 source, and which blocks are refused.
#![cfg(test)]

pub mod common;

use std::process::Command;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use common::{answer, connection, server};
use semaffore_config::{CredentialsKind, S3Connection};
use semaffore_core::{Scrubber, Source, SourceError};
use semaffore_s3::S3Source;

/// `static-id`, `chain-id`, `issued-id`: the access key ids that tell the signers apart.
const STATIC_ID: &str = "c3RhdGljLWlk";
const CHAIN_ID: &str = "Y2hhaW4taWQ=";
const ISSUED_ID: &str = "aXNzdWVkLWlk";
/// `signing-value`, `session-value`, `identity-value`, `external-value`.
const SIGNING: &str = "c2lnbmluZy12YWx1ZQ==";
const SESSION: &str = "c2Vzc2lvbi12YWx1ZQ==";
const IDENTITY: &str = "aWRlbnRpdHktdmFsdWU=";
const EXTERNAL: &str = "ZXh0ZXJuYWwtdmFsdWU=";

/// Set in the child process of a signing row, to the name of the row.
const ROW: &str = "SEMAFFORE_S3_ROW";
/// Set in the child process of a signing row, to the address of the scripted server.
const ENDPOINT: &str = "SEMAFFORE_S3_ENDPOINT";
const TOKEN_FILE: &str = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-identity");
const NO_FILE: &str = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-no-such-file");
const ROLE: &str = "arn:aws:iam::000000000000:role/reader";

fn decoded(text: &str) -> String {
    String::from_utf8(STANDARD.decode(text).unwrap()).unwrap()
}

/// The environment of the deployment, as far as the connection names it.
fn var(name: &str) -> Option<String> {
    match name {
        "ID" => Some(decoded(STATIC_ID)),
        "SIGNING" => Some(decoded(SIGNING)),
        "SESSION" => Some(decoded(SESSION)),
        "EXTERNAL" => Some(decoded(EXTERNAL)),
        _ => None,
    }
}

/// What one request shows of its signer.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    signed_by: Option<String>,
    session: bool,
    form: Vec<String>,
}

/// The signer of a request, and the named parameters of a call of the token service.
fn seen(request: &str) -> Seen {
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    let head_lower = head.to_ascii_lowercase();
    let signed_by = head
        .split_once("Credential=")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map(|(id, _)| id.to_owned());
    let mut form: Vec<String> = body
        .split('&')
        .filter(|pair| {
            [
                "Action=",
                "ExternalId=",
                "RoleSessionName=",
                "WebIdentityToken=",
            ]
            .iter()
            .any(|name| pair.starts_with(name))
        })
        .map(str::to_owned)
        .collect();
    form.sort();
    Seen {
        signed_by,
        session: head_lower.contains("x-amz-security-token:"),
        form,
    }
}

/// The answer of the token service to `action`, with the credentials it issues.
fn issued(action: &str) -> Vec<u8> {
    let body = format!(
        "<{action}Response xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><{action}Result><Credentials>\
         <AccessKeyId>{}</AccessKeyId><SecretAccessKey>{}</SecretAccessKey><SessionToken>{}</SessionToken>\
         <Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></{action}Result></{action}Response>",
        decoded(ISSUED_ID),
        decoded(SIGNING),
        decoded(SESSION),
    );
    answer(200, "Content-Type: text/xml\r\n", &body)
}

const REFUSAL: &str = "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>";

fn object() -> Vec<u8> {
    answer(200, "ETag: \"e\"\r\n", "{}")
}

struct Row {
    name: &'static str,
    credentials: String,
    environment: Vec<(&'static str, String)>,
    /// A connection with no `endpoint`, in this region, instead of one that names the scripted server.
    region_only: Option<&'static str>,
    answers: Vec<Vec<u8>>,
    read: Result<(), SourceError>,
    want: Vec<Seen>,
}

fn signed(id: &str, session: bool) -> Seen {
    Seen {
        signed_by: Some(decoded(id)),
        session,
        form: Vec::new(),
    }
}

fn call(signed_by: Option<&str>, form: &[String]) -> Seen {
    Seen {
        signed_by: signed_by.map(decoded),
        session: false,
        form: form.to_vec(),
    }
}

fn web_identity_call(session: &str) -> Seen {
    call(
        None,
        &[
            "Action=AssumeRoleWithWebIdentity".to_owned(),
            format!("RoleSessionName={session}"),
            format!("WebIdentityToken={}", decoded(IDENTITY)),
        ],
    )
}

/// The environment that gives the default chain its keys.
fn chain() -> Vec<(&'static str, String)> {
    vec![
        ("AWS_ACCESS_KEY_ID", decoded(CHAIN_ID)),
        ("AWS_SECRET_ACCESS_KEY", decoded(SIGNING)),
    ]
}

/// The rows of the default chain and of a static block.
fn key_rows() -> Vec<Row> {
    let fixed = "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
        secretAccessKey: {fromEnv: SIGNING}\n";
    vec![
        Row {
            name: "no block is the default chain",
            credentials: String::new(),
            environment: chain(),
            region_only: None,
            answers: vec![object()],
            read: Ok(()),
            want: vec![signed(CHAIN_ID, false)],
        },
        Row {
            name: "type chain",
            credentials: "    credentials: {type: chain}\n".to_owned(),
            environment: chain(),
            region_only: None,
            answers: vec![object()],
            read: Ok(()),
            want: vec![signed(CHAIN_ID, false)],
        },
        Row {
            name: "type chain finds a web identity token file, as IRSA sets it",
            credentials: "    credentials: {type: chain}\n".to_owned(),
            environment: vec![
                ("AWS_ROLE_ARN", ROLE.to_owned()),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", TOKEN_FILE.to_owned()),
                ("AWS_ROLE_SESSION_NAME", "pod".to_owned()),
            ],
            region_only: None,
            answers: vec![issued("AssumeRoleWithWebIdentity"), object()],
            read: Ok(()),
            want: vec![web_identity_call("pod"), signed(ISSUED_ID, true)],
        },
        Row {
            name: "static wins over the environment",
            credentials: fixed.to_owned(),
            environment: chain(),
            region_only: None,
            answers: vec![object()],
            read: Ok(()),
            want: vec![signed(STATIC_ID, false)],
        },
        Row {
            name: "static with a session token",
            credentials: format!("{fixed}      sessionToken: {{fromEnv: SESSION}}\n"),
            environment: Vec::new(),
            region_only: None,
            answers: vec![object()],
            read: Ok(()),
            want: vec![signed(STATIC_ID, true)],
        },
    ]
}

/// A region that AWS does not have. The HTTPS proxy of the child is [`DEAD`], so the request for the host of the
/// region is refused on this machine and nothing leaves it.
const NO_REGION: &str = "xx-nowhere-1";

/// The rows of a connection with no `endpoint` while the environment names one.
// semaphore gives its S3 client no endpoint of the environment: the address is the one of the region
fn no_endpoint_rows() -> Vec<Row> {
    let row = |name, variable| Row {
        name,
        credentials:
            "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
            secretAccessKey: {fromEnv: SIGNING}\n    retry: {maxAttempts: 1}\n"
                .to_owned(),
        environment: vec![
            (variable, SCRIPTED.to_owned()),
            ("HTTPS_PROXY", DEAD.to_owned()),
        ],
        region_only: Some(NO_REGION),
        answers: vec![object()],
        read: Err(SourceError::failed("connect")),
        want: Vec::new(),
    };
    vec![
        row(
            "no endpoint, AWS_ENDPOINT_URL_S3 is not read",
            "AWS_ENDPOINT_URL_S3",
        ),
        row(
            "no endpoint, AWS_ENDPOINT_URL is not read",
            "AWS_ENDPOINT_URL",
        ),
    ]
}

/// Stands for the address of the scripted server in a credentials block and in the environment.
const SCRIPTED: &str = "SCRIPTED";

/// Nothing listens here.
const DEAD: &str = "http://127.0.0.1:1";

/// The rows that ask the token service.
// semaphore gives its token service client no endpoint of the environment: `stsEndpoint` is the only override
fn token_service_rows() -> Vec<Row> {
    let mut rows = explicit_rows();
    for row in &mut rows {
        row.environment
            .push(("AWS_ENDPOINT_URL_STS", DEAD.to_owned()));
        row.environment.push(("AWS_ENDPOINT_URL", DEAD.to_owned()));
    }
    rows
}

fn explicit_rows() -> Vec<Row> {
    let web = |more: &str, file: &str| {
        format!(
            "    credentials:\n      type: webIdentity\n      roleArn: {ROLE}\n      tokenFile: {file}\n      stsEndpoint: {SCRIPTED}\n{more}"
        )
    };
    vec![
        Row {
            name: "web identity",
            credentials: web("", TOKEN_FILE),
            environment: Vec::new(),
            region_only: None,
            answers: vec![issued("AssumeRoleWithWebIdentity"), object()],
            read: Ok(()),
            want: vec![web_identity_call("semaffore"), signed(ISSUED_ID, true)],
        },
        Row {
            name: "web identity with a session name",
            credentials: web("      sessionName: relay\n", TOKEN_FILE),
            environment: Vec::new(),
            region_only: None,
            answers: vec![issued("AssumeRoleWithWebIdentity"), object()],
            read: Ok(()),
            want: vec![web_identity_call("relay"), signed(ISSUED_ID, true)],
        },
        Row {
            name: "web identity that the token service refuses",
            credentials: web("", TOKEN_FILE),
            environment: Vec::new(),
            region_only: None,
            answers: vec![answer(403, "Content-Type: text/xml\r\n", REFUSAL)],
            read: Err(SourceError::failed("connect")),
            want: vec![web_identity_call("semaffore")],
        },
        Row {
            name: "web identity whose token file is not there",
            credentials: web("", NO_FILE),
            environment: Vec::new(),
            region_only: None,
            answers: Vec::new(),
            read: Err(SourceError::failed("connect")),
            want: Vec::new(),
        },
        Row {
            name: "an assumed role, with the chain as its source",
            credentials: format!(
                "    credentials:\n      type: assumeRole\n      roleArn: {ROLE}\n      \
                 externalId: {{fromEnv: EXTERNAL}}\n      \
                 stsEndpoint: {SCRIPTED}\n"
            ),
            environment: chain(),
            region_only: None,
            answers: vec![issued("AssumeRole"), object()],
            read: Ok(()),
            want: vec![
                call(
                    Some(CHAIN_ID),
                    &[
                        "Action=AssumeRole".to_owned(),
                        format!("ExternalId={}", decoded(EXTERNAL)),
                        "RoleSessionName=semaffore".to_owned(),
                    ],
                ),
                signed(ISSUED_ID, true),
            ],
        },
        Row {
            name: "a token service endpoint written as a block scalar",
            credentials: format!(
                "    credentials:\n      type: assumeRole\n      roleArn: {ROLE}\n      \
                 externalId: {{fromEnv: EXTERNAL}}\n      \
                 stsEndpoint: |\n        {SCRIPTED}\n"
            ),
            environment: chain(),
            region_only: None,
            answers: vec![issued("AssumeRole"), object()],
            read: Ok(()),
            want: vec![
                call(
                    Some(CHAIN_ID),
                    &[
                        "Action=AssumeRole".to_owned(),
                        format!("ExternalId={}", decoded(EXTERNAL)),
                        "RoleSessionName=semaffore".to_owned(),
                    ],
                ),
                signed(ISSUED_ID, true),
            ],
        },
    ]
}

/// The rows that ask the token service of the region, as the connection names no `stsEndpoint`, while the environment
/// names one: nothing reaches the scripted server.
fn region_token_service_rows() -> Vec<Row> {
    let row = |name, credentials: String, environment: Vec<(&'static str, String)>| Row {
        name,
        credentials: format!("{credentials}    retry: {{maxAttempts: 1}}\n"),
        environment: [
            environment,
            vec![
                ("AWS_ENDPOINT_URL_STS", SCRIPTED.to_owned()),
                ("AWS_ENDPOINT_URL", SCRIPTED.to_owned()),
                ("HTTPS_PROXY", DEAD.to_owned()),
            ],
        ]
        .concat(),
        region_only: Some(NO_REGION),
        answers: vec![object()],
        read: Err(SourceError::failed("connect")),
        want: Vec::new(),
    };
    vec![
        row(
            "no stsEndpoint, an assumed role does not read the endpoint variables",
            format!("    credentials:\n      type: assumeRole\n      roleArn: {ROLE}\n"),
            chain(),
        ),
        row(
            "no stsEndpoint, web identity does not read the endpoint variables",
            format!(
                "    credentials:\n      type: webIdentity\n      roleArn: {ROLE}\n      tokenFile: {TOKEN_FILE}\n"
            ),
            Vec::new(),
        ),
    ]
}

/// The rows of a named endpoint while the environment asks for a variant of the AWS endpoints.
// semaphore builds its clients by hand and takes the variants from the client block alone
fn endpoint_variant_rows() -> Vec<Row> {
    let row = |name, variable| Row {
        name,
        credentials: format!(
            "    credentials:\n      type: assumeRole\n      roleArn: {ROLE}\n      stsEndpoint: {SCRIPTED}\n    retry: {{maxAttempts: 1}}\n"
        ),
        environment: [chain(), vec![(variable, "true".to_owned())]].concat(),
        region_only: None,
        answers: vec![issued("AssumeRole"), object()],
        read: Ok(()),
        want: vec![
            call(
                Some(CHAIN_ID),
                &[
                    "Action=AssumeRole".to_owned(),
                    "RoleSessionName=semaffore".to_owned(),
                ],
            ),
            signed(ISSUED_ID, true),
        ],
    };
    vec![
        row("the FIPS variable is not read", "AWS_USE_FIPS_ENDPOINT"),
        row(
            "the dual stack variable is not read",
            "AWS_USE_DUALSTACK_ENDPOINT",
        ),
    ]
}

/// The refusal of a web identity token that the token service gives while the key of the issuer is not yet known.
const UNKNOWN_TOKEN: &str = "<ErrorResponse><Error><Type>Sender</Type><Code>InvalidIdentityToken</Code></Error></ErrorResponse>";

// semaphore's provider asks again after this code (`stscreds.WebIdentityRoleProvider`)
fn retried_identity_rows() -> Vec<Row> {
    vec![Row {
        name: "web identity asks again after InvalidIdentityToken",
        credentials: format!(
            "    credentials:\n      type: webIdentity\n      roleArn: {ROLE}\n      tokenFile: {TOKEN_FILE}\n      stsEndpoint: {SCRIPTED}\n"
        ),
        environment: Vec::new(),
        region_only: None,
        answers: vec![
            answer(400, "Content-Type: text/xml\r\n", UNKNOWN_TOKEN),
            issued("AssumeRoleWithWebIdentity"),
            object(),
        ],
        read: Ok(()),
        want: vec![
            web_identity_call("semaffore"),
            web_identity_call("semaffore"),
            signed(ISSUED_ID, true),
        ],
    }]
}

/// The rows, each run in a process of its own.
fn all_rows() -> impl Iterator<Item = Row> {
    key_rows()
        .into_iter()
        .chain(token_service_rows())
        .chain(no_endpoint_rows())
        .chain(region_token_service_rows())
        .chain(endpoint_variant_rows())
        .chain(retried_identity_rows())
}

/// The child process of one row: its environment is the one of the row, which the AWS SDK reads by itself.
async fn read_as(row: Row, endpoint: &str) {
    let mut settings = connection(endpoint, &row.credentials.replace(SCRIPTED, endpoint));
    if let Some(region) = row.region_only {
        settings.endpoint = None;
        region.clone_into(&mut settings.region);
    }
    let scrubber = Scrubber::default();
    let store = S3Source::connect_scrubbed("store", &settings, &var, &scrubber)
        .await
        .unwrap();
    let got = store.read("f.json").await.map(drop);
    assert_eq!(got, row.read, "{}", row.name);
    // what a web identity reads and is issued is never in a panic line
    if row.name == "web identity" {
        let held = [IDENTITY, ISSUED_ID, SIGNING, SESSION]
            .map(|value| scrubber.scrub(&decoded(value)) == "[redacted]");
        assert_eq!(held, [true; 4], "{}", row.name);
    }
}

// the SDK reads its environment from the process, so each row runs in a process of its own
#[tokio::test]
async fn the_credentials_block_decides_who_signs() {
    if let Ok(name) = std::env::var(ROW) {
        let row = all_rows().find(|row| row.name == name).unwrap();
        read_as(row, &std::env::var(ENDPOINT).unwrap()).await;
        return;
    }
    std::fs::write(TOKEN_FILE, decoded(IDENTITY)).unwrap();
    for row in all_rows() {
        let (endpoint, requests) = server(row.answers).await;
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.args(["--exact", "the_credentials_block_decides_who_signs"]);
        for (name, _) in std::env::vars_os() {
            let text = name.to_string_lossy().to_ascii_uppercase();
            // the SDK reads the proxy variables too
            if text.starts_with("AWS_") || text.ends_with("_PROXY") {
                child.env_remove(name);
            }
        }
        child
            .env(ROW, row.name)
            .env(ENDPOINT, &endpoint)
            .env("AWS_ENDPOINT_URL_STS", &endpoint)
            .env("AWS_CONFIG_FILE", NO_FILE)
            .env("AWS_SHARED_CREDENTIALS_FILE", NO_FILE)
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .envs(
                row.environment
                    .iter()
                    .map(|(name, value)| (name, value.replace(SCRIPTED, &endpoint))),
            );
        let output = tokio::task::spawn_blocking(move || child.output())
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && text.contains("1 passed"),
            "{}: {text}",
            row.name
        );
        let got: Vec<Seen> = requests.try_iter().map(|r| seen(&r)).collect();
        assert_eq!(got, row.want, "{}", row.name);
    }
}

type Change = fn(&mut S3Connection);

fn credentials(connection: &mut S3Connection) -> &mut semaffore_config::Credentials {
    connection.credentials.as_mut().unwrap()
}

fn unset() -> Option<semaffore_config::Secret> {
    let settings = connection(
        "http://127.0.0.1:1",
        "    credentials:\n      type: static\n      accessKeyId: {fromEnv: UNSET}\n      \
         secretAccessKey: {fromEnv: UNSET}\n",
    );
    settings.credentials?.access_key_id
}

struct Refusal {
    name: &'static str,
    change: Change,
    want: &'static str,
}

/// Changes of a good static block that leave nothing to build.
fn refusals() -> Vec<Refusal> {
    vec![
        Refusal {
            name: "no bucket",
            change: |c| c.bucket = None,
            want: "NoBucket(\"store\")",
        },
        Refusal {
            name: "an empty bucket",
            change: |c| c.bucket = Some(String::new()),
            want: "NoBucket(\"store\")",
        },
        Refusal {
            name: "a CA bundle",
            change: |c| c.ca_bundle_file = Some("ca.pem".to_owned()),
            want: "CaBundle(\"store\")",
        },
        Refusal {
            name: "another retry mode",
            change: |c| {
                c.client.insert("retryMode".to_owned(), "legacy".into());
            },
            want: "RetryMode(\"store\")",
        },
        Refusal {
            name: "attempts below zero",
            change: |c| {
                let settings = connection("http://127.0.0.1:1", "    retry: {maxAttempts: 2}\n");
                c.retry = settings.retry;
                c.retry.as_mut().unwrap().max_attempts = Some(-1);
            },
            want: "Attempts(\"store\")",
        },
        Refusal {
            name: "static without the key id",
            change: |c| credentials(c).access_key_id = None,
            want: "Secret(\"store\")",
        },
        Refusal {
            name: "static without the secret key",
            change: |c| credentials(c).secret_access_key = None,
            want: "Secret(\"store\")",
        },
        Refusal {
            name: "a key id that cannot be read",
            change: |c| credentials(c).access_key_id = unset(),
            want: "SecretUnresolved { connection: \"store\", key: \"accessKeyId\" }",
        },
        Refusal {
            name: "a secret key that cannot be read",
            change: |c| credentials(c).secret_access_key = unset(),
            want: "SecretUnresolved { connection: \"store\", key: \"secretAccessKey\" }",
        },
        Refusal {
            name: "a session token that cannot be read",
            change: |c| credentials(c).session_token = unset(),
            want: "SecretUnresolved { connection: \"store\", key: \"sessionToken\" }",
        },
        Refusal {
            name: "an external id that cannot be read",
            change: |c| {
                let block = credentials(c);
                block.kind = Some(CredentialsKind::AssumeRole);
                block.role_arn = Some(ROLE.to_owned());
                block.external_id = unset();
            },
            want: "SecretUnresolved { connection: \"store\", key: \"externalId\" }",
        },
        Refusal {
            name: "an assumed role without the role",
            change: |c| credentials(c).kind = Some(CredentialsKind::AssumeRole),
            want: "Credentials(\"store\")",
        },
        Refusal {
            name: "web identity without the role",
            change: |c| {
                let block = credentials(c);
                block.kind = Some(CredentialsKind::WebIdentity);
                block.token_file = Some(TOKEN_FILE.to_owned());
            },
            want: "Credentials(\"store\")",
        },
        Refusal {
            name: "web identity without the token file",
            change: |c| {
                let block = credentials(c);
                block.kind = Some(CredentialsKind::WebIdentity);
                block.role_arn = Some(ROLE.to_owned());
            },
            want: "Credentials(\"store\")",
        },
    ]
}

// the bootstrap file is refused for most of these; the adapter holds for itself
#[tokio::test]
async fn an_unusable_connection_is_refused_when_it_is_built() {
    for case in refusals() {
        let mut settings = connection(
            "http://127.0.0.1:1",
            "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
             secretAccessKey: {fromEnv: SIGNING}\n",
        );
        (case.change)(&mut settings);
        let got = S3Source::connect("store", &settings, &var).await;
        let got = got.map(drop).map_err(|e| format!("{e:?}"));
        assert_eq!(got, Err(case.want.to_owned()), "{}", case.name);
    }
}
