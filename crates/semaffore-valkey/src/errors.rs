//! Error classes: what a client error means, for the lookups, the writes and the start check.

use glide::GlideError;
use semaffore_core::poll::Class;
use semaffore_core::segments::StoreError;

use super::{Failure, without_address};

/// Does the error say that the user may not run a command (semaphore `valkeysegment.isDenied`)?
///
/// A `NOPERM`, a command or subcommand the server does not know, or an `EXEC` aborted because of a `NOPERM`. No other error says anything of
/// the permissions of the user.
#[must_use]
pub fn is_denied(err: &GlideError) -> bool {
    let (GlideError::Request(message) | GlideError::ExecAbort(message)) = err else {
        return false;
    };
    reply_code(err).as_deref() == Some("NOPERM")
        || message.contains("NOPERM")
        || message.contains("unknown command")
        || message.contains("unknown subcommand")
}

/// Does the error refuse `MULTI` or `EXEC` themselves?
///
/// Semaphore reads the denial only from the replies of `MULTI` and
/// `EXEC` (`transport.go` `transaction`); a refused queued command (a lookup command the user may not run) is that
/// lookup's error. GLIDE hands over the first error reply of the transaction, so the command the text names tells which
/// reply it was.
#[must_use]
pub fn is_transaction_denied(err: &GlideError) -> bool {
    if !is_denied(err) {
        return false;
    }
    let (GlideError::Request(message) | GlideError::ExecAbort(message)) = err else {
        return false;
    };
    if let Some(name) = named_command(message) {
        return matches!(name.as_str(), "multi" | "exec");
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("unknown command 'multi'") || lower.contains("unknown command 'exec'")
}

/// GLIDE words the server error as `... - ReadOnly: You can't write ...`; a raw reply or the reason of an aborted
/// transaction keeps the server code `READONLY`.
fn is_read_only(message: &str) -> bool {
    message.contains("ReadOnly:") || message.contains("READONLY")
}

/// What GLIDE 0.10.0 says when no address of a standalone connection is a primary.
///
/// The client exposes no error kind for it (the error is a [`GlideError::Connection`] with this text), so the text is
/// matched here, in this one place; a row against a real replica pins it to the version.
pub const NO_PRIMARY: &str = "No primary node found";

/// Does the error say that the endpoint has no primary?
///
/// At the connect it is a [`GlideError::Connection`]; on a lazy
/// client that connects with its first request it is a [`GlideError::Request`] (`Standalone connect failed - IoError:
/// Received error: No primary node found`). Both carry the one text.
#[must_use]
pub fn is_no_primary(err: &GlideError) -> bool {
    matches!(err, GlideError::Connection(message) | GlideError::Request(message) if message.contains(NO_PRIMARY))
}

/// The [`StoreError`] of a client error.
///
/// A `READONLY` reply (a write sent to a replica, also as the reason of an
/// aborted `MULTI`/`EXEC`) is [`StoreError::ReadOnly`]: a fault of the configuration that a retry cannot cure.
/// Semaphore treats `READONLY` the same way (`exporter/kvusage` judge: the exporter stops writing and says so once).
#[must_use]
pub fn classify(err: &GlideError) -> StoreError {
    match err {
        GlideError::Request(message) | GlideError::ExecAbort(message) if is_read_only(message) => {
            StoreError::ReadOnly
        }
        GlideError::Timeout(_)
        | GlideError::Connection(_)
        | GlideError::Closing(_)
        | GlideError::CircuitBreaker(_) => StoreError::Unavailable,
        // a lazy client that cannot reach the store words it as a request error with the I/O error in the text
        GlideError::Request(message) if message.contains("IoError") => StoreError::Unavailable,
        _ if reply_code(err).as_deref() == Some("WRONGTYPE") => StoreError::WrongType,
        _ => StoreError::Protocol,
    }
}

/// Is the error a stream that cannot be trusted (semaphore `isMalformed`)?
///
/// It is neither an error reply of the server nor the end of the connection. GLIDE words a parse failure as a connection error with `ParseError` in its text, and a
/// reply it cannot turn into the shape of its command as a request error with `TypeError`. On a cluster it words a
/// parse failure as a lost connection, so only the second kind is seen there.
#[must_use]
pub fn is_malformed(err: &GlideError) -> bool {
    match err {
        GlideError::Connection(message)
        | GlideError::Request(message)
        | GlideError::ExecAbort(message) => {
            message.contains("ParseError") || message.contains("TypeError")
        }
        _ => false,
    }
}

impl From<Failure> for StoreError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Batch(err) => err,
            Failure::Malformed => Self::Protocol,
        }
    }
}

impl Failure {
    pub(super) fn of(err: &GlideError) -> Self {
        if is_malformed(err) {
            Self::Malformed
        } else if matches!(err, GlideError::Timeout(_)) {
            // the client's own timeout is the lookup timeout too
            Self::Batch(StoreError::Timeout)
        } else {
            Self::Batch(classify(err))
        }
    }
}

/// The reply of the server to a write or a single read, by its code (semaphore `exporter/kvusage` `judge.go`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WriteError {
    /// `READONLY`: the endpoint is a replica. The write is owed and not retried now (`readOnlyVerdict`).
    ReadOnly,
    /// A reply that Go drops for good (`refusedForGood`: `ERR`, `NOPERM`, `WRONGTYPE`), with the command the reply
    /// names (`'set' command` in the text of a `NOPERM`), in lower case.
    Refused {
        /// The reply code.
        code: String,
        /// The command the reply names, if it does.
        command: Option<String>,
    },
    /// Any other reply (`LOADING`, `MASTERDOWN`, `BUSY`, `TRYAGAIN`, `CLUSTERDOWN`, `OOM`, `EXECABORT`, a reply with no
    /// code word): nothing was applied, the counts stay owed and are sent again.
    Owed,
    /// No answer: a timeout, a lost connection. The transaction may have been applied.
    Lost,
}

/// The `kind` words of GLIDE 0.10 error texts and the server code each one stands for: the client keeps the code only
/// in these words (`An error was signalled by the server: - PermissionDenied: ...`) or, for a code it does not know,
/// as the first word of the text (`WRONGTYPE: Operation against ...`).
const KIND_CODES: [(&str, &str); 13] = [
    ("ResponseError", "ERR"),
    ("ExecAbortError", "EXECABORT"),
    ("BusyLoadingError", "LOADING"),
    ("NoScriptError", "NOSCRIPT"),
    ("Moved", "MOVED"),
    ("Ask", "ASK"),
    ("TryAgain", "TRYAGAIN"),
    ("ClusterDown", "CLUSTERDOWN"),
    ("CrossSlot", "CROSSSLOT"),
    ("MasterDown", "MASTERDOWN"),
    ("ReadOnly", "READONLY"),
    ("NotBusy", "NOTBUSY"),
    ("PermissionDenied", "NOPERM"),
];

/// `[A-Z][A-Z0-9_]{0,31}`, the code word of a reply (Go `replycode.valid`).
fn is_code_word(word: &str) -> bool {
    let mut chars = word.chars();
    chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && word.len() <= 32
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// The server code of an error reply in a GLIDE error, `None` for a transport error or a text with no code word
/// (Go `replyCodeOf` / `NewReplyError`: a text with no code word is never `ERR`).
#[must_use]
pub fn reply_code(err: &GlideError) -> Option<String> {
    let (GlideError::Request(message) | GlideError::ExecAbort(message)) = err else {
        return None;
    };
    if let Some((_, rest)) = message.split_once("signalled by the server: - ") {
        let kind = rest.split(':').next()?;
        return KIND_CODES
            .iter()
            .find(|(word, _)| *word == kind)
            .map(|(_, code)| (*code).to_owned());
    }
    let word = message.split([':', ' ']).next()?;
    is_code_word(word).then(|| word.to_owned())
}

/// The command a reply text names. A `NOPERM` text is `User <name> has no permissions to run the '<command>' command`
/// in Valkey 9 (`'<command>|<subcommand>'` for a subcommand): the command is the token after the last `to run the '`
/// up to the next quote, and the text must go on with `' command`. The user name comes before it, and the server
/// forbids spaces in a name, so no name can carry that text. Another text (`wrong number of arguments for 'x'
/// command`) has no user name: the quoted word before `' command`.
fn named_command(message: &str) -> Option<String> {
    if let Some((_, after)) = message.rsplit_once("to run the '") {
        let (name, rest) = after.split_once('\'')?;
        return rest
            .starts_with(" command")
            .then(|| name.to_ascii_lowercase());
    }
    let (before, _) = message.split_once("' command")?;
    let (_, name) = before.rsplit_once('\'')?;
    Some(name.to_ascii_lowercase())
}

/// Go `refusedForGood`.
fn refused_for_good(code: &str) -> bool {
    matches!(code, "NOPERM" | "WRONGTYPE" | "ERR")
}

/// The [`WriteError`] of a client error: the one table of the reply codes (Go `judge`, `refusedForGood`,
/// `readOnlyVerdict`).
#[must_use]
pub fn classify_write(err: &GlideError) -> WriteError {
    match err {
        GlideError::Request(message) | GlideError::ExecAbort(message) => {
            match reply_code(err).as_deref() {
                Some("READONLY") => WriteError::ReadOnly,
                Some(code) if refused_for_good(code) => WriteError::Refused {
                    code: code.to_owned(),
                    command: named_command(message),
                },
                _ if is_read_only(message) => WriteError::ReadOnly,
                _ => WriteError::Owed,
            }
        }
        GlideError::Timeout(_) | GlideError::Connection(_) | GlideError::Closing(_) => {
            WriteError::Lost
        }
        _ => WriteError::Owed,
    }
}

/// The class of a client error for the start check (semaphore `connectcheck.Classify` and `OfReplyCode`), decided by
/// the KIND of the error, never by a word anywhere in its text.
///
/// | what the client gives | Go | class |
/// |---|---|---|
/// | the `Timeout` kind, or a message that is exactly `timed out` | `context.DeadlineExceeded` | `timeout` |
/// | a server reply whose FIRST word is `NOPERM` | `OfReplyCode` | `permission` |
/// | a server reply whose first word is `WRONGPASS` or `NOAUTH`, or an `invalid username-password` message | `OfReplyCode` | `auth` |
/// | a message that STARTS with `Connection refused` (the `io::Error` text) | `syscall.ECONNREFUSED` | `refused` |
/// | a message that STARTS with `failed to lookup address` | `*net.DNSError` | `dns` |
/// | anything else | | `other` |
///
/// The address the relay supplied is cut out before any test (`without_address`), so a host name holding `tls`,
/// `dns` or `noauth` decides nothing. The client reports a failure to make the connection (refused, no such name, TLS)
/// as `timed out` and nothing more, so a `timeout` here is refined by the relay's own dial (`ValkeyStore::probe`, [`dial`](super::dial)).
#[must_use]
pub fn classify_check(err: &GlideError) -> Class {
    if matches!(err, GlideError::Timeout(_)) {
        return Class::Timeout;
    }
    let message = without_address(err.message());
    match reply_code(&GlideError::Request(message.to_owned())).as_deref() {
        Some("NOPERM") => return Class::Permission,
        Some("WRONGPASS" | "NOAUTH") => return Class::Auth,
        _ => {}
    }
    // a server reply (a request error that the client did not wrap in a connect failure of its own, which names the
    // address) is classed by its code alone: its text cannot say refused, dns or timeout
    if matches!(err, GlideError::Request(_) | GlideError::ExecAbort(_))
        && message.len() == err.message().len()
    {
        return Class::Other;
    }
    if message.starts_with("invalid username-password")
        || message.starts_with("AuthenticationFailed")
    {
        Class::Auth
    } else if message.starts_with("Connection refused") {
        Class::Refused
    } else if message.starts_with("failed to lookup address") {
        Class::Dns
    } else if message.trim_end() == "timed out" || message.starts_with("Connection timed out") {
        Class::Timeout
    } else {
        Class::Other
    }
}
