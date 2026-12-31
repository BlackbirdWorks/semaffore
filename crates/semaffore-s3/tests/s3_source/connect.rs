//! The connection key `credentials`: who signs the requests of the S3 source, and which blocks are refused.

use std::process::Command;

use crate::common::{answer, connection, file_credentials, server, source, source_of};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_config::{CredentialsKind, S3Connection};
use semaffore_core::{Source, SourceError};
use semaffore_s3::S3Source;

/// The access key ids that tell the signers apart, base64.
const STATIC_ID: &str = "c3RhdGljLWlk";
const CHAIN_ID: &str = "Y2hhaW4taWQ=";
const ISSUED_ID: &str = "aXNzdWVkLWlk";
/// The secret values of the signing rows, base64.
const SIGNING: &str = "c2lnbmluZy12YWx1ZQ==";
const SESSION: &str = "c2Vzc2lvbi12YWx1ZQ==";
const IDENTITY: &str = "aWRlbnRpdHktdmFsdWU=";
const EXTERNAL: &str = "ZXh0ZXJuYWwtdmFsdWU=";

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
    credentials: String,
    environment: Vec<(&'static str, String)>,
    /// A connection with no `endpoint`, in this region, instead of one that names the scripted server.
    region_only: Option<&'static str>,
    answers: Vec<Vec<u8>>,
    read: Result<(), SourceError>,
    want: Vec<Seen>,
}

/// A row whose read succeeds.
fn reads(
    credentials: impl Into<String>,
    environment: Vec<(&'static str, String)>,
    answers: Vec<Vec<u8>>,
    want: Vec<Seen>,
) -> Row {
    Row {
        credentials: credentials.into(),
        environment,
        region_only: None,
        answers,
        read: Ok(()),
        want,
    }
}

/// A row whose read fails to connect.
fn fails(
    credentials: impl Into<String>,
    environment: Vec<(&'static str, String)>,
    answers: Vec<Vec<u8>>,
    want: Vec<Seen>,
) -> Row {
    Row {
        read: Err(SourceError::failed("connect")),
        ..reads(credentials, environment, answers, want)
    }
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

const STATIC_BLOCK: &str = "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
    secretAccessKey: {fromEnv: SIGNING}\n";

/// Stands for the address of the scripted server in a credentials block and in the environment.
const SCRIPTED: &str = "SCRIPTED";

/// Nothing listens here.
const DEAD: &str = "http://127.0.0.1:1";

/// A region that AWS does not have. The HTTPS proxy of the child is [`DEAD`], so the request for the host of the
/// region is refused on this machine and nothing leaves it.
const NO_REGION: &str = "xx-nowhere-1";

/// The refusal of a web identity token that the token service gives while the key of the issuer is not yet known.
const UNKNOWN_TOKEN: &str = "<ErrorResponse><Error><Type>Sender</Type><Code>InvalidIdentityToken</Code></Error></ErrorResponse>";

fn web_identity(more: &str, file: &str) -> String {
    format!(
        "    credentials:\n      type: webIdentity\n      roleArn: {ROLE}\n      tokenFile: {file}\n      stsEndpoint: {SCRIPTED}\n{more}"
    )
}

fn assume_role(more: &str) -> String {
    format!("    credentials:\n      type: assumeRole\n      roleArn: {ROLE}\n{more}")
}

/// The call that assumes the role, signed by the chain.
fn role_call(external_id: Option<&str>) -> Seen {
    let mut form = vec!["Action=AssumeRole".to_owned()];
    form.extend(external_id.map(|id| format!("ExternalId={}", decoded(id))));
    form.push("RoleSessionName=semaffore".to_owned());
    call(Some(CHAIN_ID), &form)
}

// semaphore gives its token service client no endpoint of the environment: `stsEndpoint` is the only override
fn dead_sts(mut row: Row) -> Row {
    for name in ["AWS_ENDPOINT_URL_STS", "AWS_ENDPOINT_URL"] {
        row.environment.push((name, DEAD.to_owned()));
    }
    row
}

fn no_block() -> Row {
    reads("", chain(), vec![object()], vec![signed(CHAIN_ID, false)])
}

fn type_chain() -> Row {
    reads(
        "    credentials: {type: chain}\n",
        chain(),
        vec![object()],
        vec![signed(CHAIN_ID, false)],
    )
}

fn default_session() -> Row {
    dead_sts(reads(
        web_identity("", TOKEN_FILE),
        Vec::new(),
        vec![issued("AssumeRoleWithWebIdentity"), object()],
        vec![web_identity_call("semaffore"), signed(ISSUED_ID, true)],
    ))
}

fn irsa() -> Row {
    let environment = vec![
        ("AWS_ROLE_ARN", ROLE.to_owned()),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", TOKEN_FILE.to_owned()),
        ("AWS_ROLE_SESSION_NAME", "pod".to_owned()),
    ];
    reads(
        "    credentials: {type: chain}\n",
        environment,
        vec![issued("AssumeRoleWithWebIdentity"), object()],
        vec![web_identity_call("pod"), signed(ISSUED_ID, true)],
    )
}

fn static_over_environment() -> Row {
    reads(
        STATIC_BLOCK,
        chain(),
        vec![object()],
        vec![signed(STATIC_ID, false)],
    )
}

fn static_session() -> Row {
    reads(
        format!("{STATIC_BLOCK}      sessionToken: {{fromEnv: SESSION}}\n"),
        Vec::new(),
        vec![object()],
        vec![signed(STATIC_ID, true)],
    )
}

fn named_session() -> Row {
    dead_sts(reads(
        web_identity("      sessionName: relay\n", TOKEN_FILE),
        Vec::new(),
        vec![issued("AssumeRoleWithWebIdentity"), object()],
        vec![web_identity_call("relay"), signed(ISSUED_ID, true)],
    ))
}

fn refused_identity() -> Row {
    dead_sts(fails(
        web_identity("", TOKEN_FILE),
        Vec::new(),
        vec![answer(403, "Content-Type: text/xml\r\n", REFUSAL)],
        vec![web_identity_call("semaffore")],
    ))
}

fn no_token_file() -> Row {
    dead_sts(fails(
        web_identity("", NO_FILE),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    ))
}

fn assumed_role(sts_endpoint: &str) -> Row {
    let more = format!("      externalId: {{fromEnv: EXTERNAL}}\n      {sts_endpoint}\n");
    dead_sts(reads(
        assume_role(&more),
        chain(),
        vec![issued("AssumeRole"), object()],
        vec![role_call(Some(EXTERNAL)), signed(ISSUED_ID, true)],
    ))
}

// semaphore gives its S3 client no endpoint of the environment: the address is the one of the region
fn no_endpoint(variable: &'static str) -> Row {
    let environment = vec![
        (variable, SCRIPTED.to_owned()),
        ("HTTPS_PROXY", DEAD.to_owned()),
    ];
    let credentials = format!("{STATIC_BLOCK}    retry: {{maxAttempts: 1}}\n");
    Row {
        region_only: Some(NO_REGION),
        ..fails(credentials, environment, vec![object()], Vec::new())
    }
}

/// No `stsEndpoint`, so the token service of the region is asked while the environment names one: nothing reaches the
/// scripted server.
fn region_token_service(credentials: &str, mut environment: Vec<(&'static str, String)>) -> Row {
    environment.extend([
        ("AWS_ENDPOINT_URL_STS", SCRIPTED.to_owned()),
        ("AWS_ENDPOINT_URL", SCRIPTED.to_owned()),
        ("HTTPS_PROXY", DEAD.to_owned()),
    ]);
    let credentials = format!("{credentials}    retry: {{maxAttempts: 1}}\n");
    Row {
        region_only: Some(NO_REGION),
        ..fails(credentials, environment, vec![object()], Vec::new())
    }
}

fn region_assumed_role() -> Row {
    region_token_service(&assume_role(""), chain())
}

fn region_web_identity() -> Row {
    let credentials = format!(
        "    credentials:\n      type: webIdentity\n      roleArn: {ROLE}\n      tokenFile: {TOKEN_FILE}\n"
    );
    region_token_service(&credentials, Vec::new())
}

// semaphore builds its clients by hand and takes the variants from the client block alone
fn endpoint_variant(variable: &'static str) -> Row {
    let more = format!("      stsEndpoint: {SCRIPTED}\n    retry: {{maxAttempts: 1}}\n");
    reads(
        assume_role(&more),
        [chain(), vec![(variable, "true".to_owned())]].concat(),
        vec![issued("AssumeRole"), object()],
        vec![role_call(None), signed(ISSUED_ID, true)],
    )
}

// semaphore's provider asks again after this code (`stscreds.WebIdentityRoleProvider`)
fn retried_identity() -> Row {
    reads(
        web_identity("", TOKEN_FILE),
        Vec::new(),
        vec![
            answer(400, "Content-Type: text/xml\r\n", UNKNOWN_TOKEN),
            issued("AssumeRoleWithWebIdentity"),
            object(),
        ],
        vec![
            web_identity_call("semaffore"),
            web_identity_call("semaffore"),
            signed(ISSUED_ID, true),
        ],
    )
}

/// The child process of one row: its environment is the one of the row, which the AWS SDK reads by itself.
async fn read_as(row: Row, endpoint: &str) {
    let mut settings = connection(endpoint, &row.credentials.replace(SCRIPTED, endpoint));
    if let Some(region) = row.region_only {
        settings.endpoint = None;
        region.clone_into(&mut settings.region);
    }
    let store = S3Source::connect("store", &settings, &var).await.unwrap();
    assert_eq!(store.read("f.json").await.map(drop), row.read);
}

/// The token file, replaced whole: the rows run at once and all name it.
fn write_token(test: &str) {
    let own = format!("{TOKEN_FILE}.{}", test.replace(':', "-"));
    std::fs::write(&own, decoded(IDENTITY)).unwrap();
    std::fs::rename(own, TOKEN_FILE).unwrap();
}

// the SDK reads its environment from the process, so each row runs in a process of its own: this same test
#[rstest]
#[case::no_block_is_the_default_chain(no_block())]
#[case::type_chain(type_chain())]
#[case::type_chain_finds_a_web_identity_token_file_as_irsa_sets_it(irsa())]
#[case::static_wins_over_the_environment(static_over_environment())]
#[case::static_with_a_session_token(static_session())]
#[case::web_identity(default_session())]
#[case::web_identity_with_a_session_name(named_session())]
#[case::web_identity_that_the_token_service_refuses(refused_identity())]
#[case::web_identity_whose_token_file_is_not_there(no_token_file())]
#[case::an_assumed_role_with_the_chain_as_its_source(assumed_role("stsEndpoint: SCRIPTED"))]
#[case::a_token_service_endpoint_written_as_a_block_scalar(assumed_role(
    "stsEndpoint: |\n        SCRIPTED"
))]
#[case::no_endpoint_aws_endpoint_url_s3_is_not_read(no_endpoint("AWS_ENDPOINT_URL_S3"))]
#[case::no_endpoint_aws_endpoint_url_is_not_read(no_endpoint("AWS_ENDPOINT_URL"))]
#[case::no_sts_endpoint_an_assumed_role_does_not_read_the_endpoint_variables(region_assumed_role())]
#[case::no_sts_endpoint_web_identity_does_not_read_the_endpoint_variables(region_web_identity())]
#[case::the_fips_variable_is_not_read(endpoint_variant("AWS_USE_FIPS_ENDPOINT"))]
#[case::the_dual_stack_variable_is_not_read(endpoint_variant("AWS_USE_DUALSTACK_ENDPOINT"))]
#[case::web_identity_asks_again_after_invalid_identity_token(retried_identity())]
#[tokio::test]
async fn connect(#[case] row: Row) {
    if let Ok(endpoint) = std::env::var(ENDPOINT) {
        read_as(row, &endpoint).await;
        return;
    }
    // the harness names the thread of a test after it
    let test = std::thread::current().name().unwrap().to_owned();
    write_token(&test);
    let (endpoint, requests) = server(row.answers).await;
    let mut child = Command::new(std::env::current_exe().unwrap());
    child.args(["--exact", &test]);
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy().to_ascii_uppercase();
        // the SDK reads the proxy variables too
        if text.starts_with("AWS_") || text.ends_with("_PROXY") {
            child.env_remove(name);
        }
    }
    child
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
        "{text}"
    );
    let got: Vec<Seen> = requests.try_iter().map(|r| seen(&r)).collect();
    assert_eq!(got, row.want);
}

/// A change of a good static block.
struct Change(fn(&mut S3Connection));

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

fn of_kind(c: &mut S3Connection, kind: CredentialsKind) -> &mut semaffore_config::Credentials {
    let block = credentials(c);
    block.kind = Some(kind);
    block
}

// the bootstrap file is refused for most of these; the adapter holds for itself
#[rstest]
#[case::no_bucket(Change(|c| c.bucket = None), "NoBucket(\"store\")")]
#[case::an_empty_bucket(Change(|c| c.bucket = Some(String::new())), "NoBucket(\"store\")")]
#[case::a_ca_bundle(Change(|c| c.ca_bundle_file = Some("ca.pem".to_owned())), "CaBundle(\"store\")")]
#[case::another_retry_mode(
    Change(|c| { c.client.insert("retryMode".to_owned(), "legacy".into()); }),
    "RetryMode(\"store\")"
)]
#[case::attempts_below_zero(
    Change(|c| {
        c.retry = connection("http://127.0.0.1:1", "    retry: {maxAttempts: 2}\n").retry;
        c.retry.as_mut().unwrap().max_attempts = Some(-1);
    }),
    "Attempts(\"store\")"
)]
#[case::static_without_the_key_id(
    Change(|c| credentials(c).access_key_id = None),
    "Secret(\"store\")"
)]
#[case::static_without_the_secret_key(
    Change(|c| credentials(c).secret_access_key = None),
    "Secret(\"store\")"
)]
#[case::a_key_id_that_cannot_be_read(
    Change(|c| credentials(c).access_key_id = unset()),
    "SecretUnresolved { connection: \"store\", key: \"accessKeyId\" }"
)]
#[case::a_secret_key_that_cannot_be_read(
    Change(|c| credentials(c).secret_access_key = unset()),
    "SecretUnresolved { connection: \"store\", key: \"secretAccessKey\" }"
)]
#[case::a_session_token_that_cannot_be_read(
    Change(|c| credentials(c).session_token = unset()),
    "SecretUnresolved { connection: \"store\", key: \"sessionToken\" }"
)]
#[case::an_external_id_that_cannot_be_read(
    Change(|c| {
        let block = of_kind(c, CredentialsKind::AssumeRole);
        block.role_arn = Some(ROLE.to_owned());
        block.external_id = unset();
    }),
    "SecretUnresolved { connection: \"store\", key: \"externalId\" }"
)]
#[case::an_assumed_role_without_the_role(
    Change(|c| { of_kind(c, CredentialsKind::AssumeRole); }),
    "Credentials(\"store\")"
)]
#[case::web_identity_without_the_role(
    Change(|c| of_kind(c, CredentialsKind::WebIdentity).token_file = Some(TOKEN_FILE.to_owned())),
    "Credentials(\"store\")"
)]
#[case::web_identity_without_the_token_file(
    Change(|c| of_kind(c, CredentialsKind::WebIdentity).role_arn = Some(ROLE.to_owned())),
    "Credentials(\"store\")"
)]
#[tokio::test]
async fn connect_errors(#[case] Change(change): Change, #[case] want: &str) {
    let mut settings = connection("http://127.0.0.1:1", STATIC_BLOCK);
    change(&mut settings);
    let got = S3Source::connect("store", &settings, &var).await;
    assert_eq!(
        got.map(drop).map_err(|e| format!("{e:?}")),
        Err(want.to_owned())
    );
}

#[rstest]
#[case::not_set("", true)]
#[case::when_supported("    responseChecksumValidation: whenSupported\n", true)]
#[case::when_required("    responseChecksumValidation: whenRequired\n", false)]
#[tokio::test]
async fn connect_the_response_checksum_setting_reaches_the_client(
    #[case] setting: &str,
    #[case] want: bool,
) {
    let (endpoint, requests) = server(vec![answer(200, "ETag: \"e\"\r\n", "{}")]).await;
    let settings = format!("{setting}{}", file_credentials());
    source_of(&connection(&endpoint, &settings))
        .await
        .read("f.json")
        .await
        .unwrap();
    let request = requests.try_recv().unwrap().to_ascii_lowercase();
    assert_eq!(request.contains("x-amz-checksum-mode: enabled"), want);
}

// the client is built with the library's serialisation of the endpoint, never with the text of the file
#[rstest]
#[case::a_block_scalar_with_its_line_end("127.0.0.1", |at: &str| format!("|\n      http://{at}"))]
#[case::spaces_around_it("127.0.0.1", |at: &str| format!("\" http://{at} \""))]
#[case::one_slash_after_the_scheme("127.0.0.1", |at: &str| format!("http:/{at}"))]
#[case::upper_case_scheme_and_host("localhost", |at: &str| format!("HTTP://{}", at.to_ascii_uppercase()))]
#[tokio::test]
async fn connect_an_endpoint_reaches_the_client_as_the_url_library_read_it(
    #[case] host: &str,
    #[case] written: impl Fn(&str) -> String,
) {
    let (endpoint, requests) = server(vec![answer(200, "ETag: \"e\"\r\n", "{}")]).await;
    let address = endpoint
        .trim_start_matches("http://")
        .replace("127.0.0.1", host);
    let got = source(&written(&address), "").await.read("f.json").await;
    assert!(got.is_ok(), "{got:?}");
    let request = requests.try_recv().unwrap().to_ascii_lowercase();
    assert!(request.starts_with("get /b/f.json"), "{request}");
    assert!(
        request.contains(&format!("\r\nhost: {address}\r\n")),
        "{request}"
    );
}
