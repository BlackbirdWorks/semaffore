//! The origin of an http or https URL that goes into a content security policy (semaphore `pkgs/weborigin`).

use std::cell::Cell;
use std::net::Ipv4Addr;

use url::{Host, SyntaxViolation, Url};

use crate::rules::web_url;

/// The longest DNS name, and the longest label of one.
const MAX_NAME_BYTES: usize = 253;
const MAX_LABEL_BYTES: usize = 63;

/// Why a URL is refused. No text holds any part of the URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OriginError {
    /// Not an http or https URL with a host.
    #[error("expected an http or https URL")]
    Url,
    /// A user name or a password.
    #[error("credentials in the URL are not allowed")]
    UserInfo,
    /// A host that is no ASCII DNS name and no IPv4 address.
    #[error(
        "the host must be a DNS name of ASCII letters, digits, hyphens and dots (an internationalised name in punycode) or an IPv4 address"
    )]
    Host,
    /// An IPv6 address.
    #[error(
        "an IPv6 address is not allowed, as a content security policy cannot name it: use a DNS name or an IPv4 address"
    )]
    Ipv6,
    /// A port out of range.
    #[error("the port must be a number from 1 to 65535")]
    Port,
    /// A query or a fragment.
    #[error("a query or a fragment is not allowed")]
    Query,
}

/// A URL that [`web_origin`] accepts, as written, together with its origin.
///
/// ```
/// use semaffore_config::PublicUrl;
///
/// let url = PublicUrl::new("https://Flags.example.com/base").unwrap();
/// assert_eq!(url.as_str(), "https://Flags.example.com/base");
/// assert_eq!(url.origin(), "https://flags.example.com");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicUrl {
    written: String,
    origin: String,
}

impl PublicUrl {
    /// Check `written` and keep it with its origin.
    ///
    /// # Errors
    /// Those of [`web_origin`].
    pub fn new(written: &str) -> Result<Self, OriginError> {
        Ok(Self {
            origin: web_origin(written)?,
            written: written.to_owned(),
        })
    }

    /// The URL as it was written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.written
    }

    /// `scheme://host[:port]` in lower case.
    #[must_use]
    pub fn origin(&self) -> &str {
        &self.origin
    }
}

/// The origin, `scheme://host[:port]`, of `raw`, built from the checked parts and in lower case. A path is allowed and
/// is not part of it.
///
/// The parts are judged as they are written: the URL library rewrites hosts (numbers to addresses, other letters to
/// ASCII ones), so it only confirms what was read.
///
/// # Errors
/// [`OriginError`] names what is wrong, never the value.
///
/// ```
/// use semaffore_config::{OriginError, web_origin};
///
/// assert_eq!(web_origin("HTTPS://Flags.Example.com/base"), Ok("https://flags.example.com".to_owned()));
/// assert_eq!(web_origin("http://[::1]"), Err(OriginError::Ipv6));
/// ```
pub fn web_origin(raw: &str) -> Result<String, OriginError> {
    if raw.chars().any(|c| c.is_ascii_control()) {
        return Err(OriginError::Url);
    }
    let (scheme, rest) = raw.split_once("://").ok_or(OriginError::Url)?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(OriginError::Url);
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() || authority.contains([' ', '\\']) {
        return Err(OriginError::Url);
    }
    if authority.contains('@') {
        return Err(OriginError::UserInfo);
    }
    if raw.contains(['?', '#']) {
        return Err(OriginError::Query);
    }
    if authority.starts_with('[') {
        return Err(web_url(raw).map_or(OriginError::Url, |_| OriginError::Ipv6));
    }
    let (host, port) = authority
        .rsplit_once(':')
        .map_or((authority, None), |(host, port)| (host, Some(port)));
    if host.contains(':') {
        return Err(OriginError::Url);
    }
    let host = checked_host(host)?;
    let port = port.map(checked_port).transpose()?;
    // what is left of the text, the path: a percent sign there starts two hex digits (Go `url.Parse`)
    if has_bad_escape(raw) {
        return Err(OriginError::Url);
    }
    if web_url(raw).as_ref().and_then(Url::host_str) != Some(host.as_str()) {
        return Err(OriginError::Url);
    }
    Ok(port.map_or_else(
        || format!("{scheme}://{host}"),
        |port| format!("{scheme}://{host}:{port}"),
    ))
}

/// Whether the URL library met a percent sign that two hex digits do not follow.
fn has_bad_escape(raw: &str) -> bool {
    let bad = Cell::new(false);
    let note = |violation| {
        if violation == SyntaxViolation::PercentDecode {
            bad.set(true);
        }
    };
    let _ = Url::options()
        .syntax_violation_callback(Some(&note))
        .parse(raw);
    bad.get()
}

fn checked_port(port: &str) -> Result<u16, OriginError> {
    if !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(OriginError::Url);
    }
    port.parse()
        .ok()
        .filter(|port| *port > 0)
        .ok_or(OriginError::Port)
}

/// The host in lower case: a canonical IPv4 address, or a DNS name as RFC 1123 has it.
fn checked_host(host: &str) -> Result<String, OriginError> {
    if host.parse::<Ipv4Addr>().is_ok() {
        return Ok(host.to_owned());
    }
    // refused before lower-casing, which maps some other letters to ASCII ones (the Kelvin sign to k)
    if !host.is_ascii() {
        return Err(OriginError::Host);
    }
    let lower = host.to_ascii_lowercase();
    let labelled = lower.len() <= MAX_NAME_BYTES && lower.split('.').all(is_label);
    // a browser reads a name whose last label is a number as an IPv4 address, which this one is not
    let numbered = lower.rsplit('.').next().is_some_and(is_number);
    // the library checks the punycode labels; a name that it rewrites was not given as it is used
    let kept = matches!(Host::parse(&lower), Ok(Host::Domain(name)) if name == lower);
    if labelled && !numbered && kept {
        Ok(lower)
    } else {
        Err(OriginError::Host)
    }
}

fn is_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= MAX_LABEL_BYTES
        && !label.starts_with('-')
        && !label.ends_with('-')
        // the two hyphens in third place are the mark of punycode alone
        && (label.get(2..4) != Some("--") || label.starts_with("xn--"))
        && label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// Whether the URL standard reads a lower case label as a number, of any size: decimal digits, or `0x` followed by
/// hexadecimal digits or by nothing.
fn is_number(label: &str) -> bool {
    label.strip_prefix("0x").map_or_else(
        || !label.is_empty() && label.bytes().all(|byte| byte.is_ascii_digit()),
        |hex| hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
    )
}
