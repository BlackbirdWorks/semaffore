//! Error classes: what a client error means, for the lookups, the writes and the start check.
//!
//! The client gives a typed kind only for a timeout, a lost or closing connection, an open circuit breaker and a failed
//! request or transaction, and the code word of an error reply. It has no kind for the rest (a denied or unknown
//! command, a replica, no primary, a broken stream, no cluster), so that is read from its text, in this file and nowhere
//! else: [`Fault::of`] turns an error into one enum, and every decision is made on that.

use glide::GlideError;
use semaffore_core::{Class, StoreError};

use super::{Failure, ServerReply, without_address};

/// What a client error says, read once from its kind and, where the client gives no kind, from its text.
enum Fault {
    Timeout,
    /// The connection failed or ended.
    Lost(Vec<Said>),
    Closing,
    CircuitOpen,
    /// A request that failed.
    Request(Reply),
    /// A transaction that was aborted.
    Aborted(Reply),
    Other,
}

/// What a failed request or transaction says.
struct Reply {
    /// The code word of the server's error reply.
    code: Option<String>,
    said: Vec<Said>,
}

/// What only the text of an error tells.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Said {
    /// A `NOPERM`, or a command or subcommand the server does not know.
    Denied,
    /// The server does not know `MULTI` or `EXEC`.
    NoTransactions,
    /// The endpoint is a replica.
    ReadOnly,
    /// An I/O error that a lazy client words as a request error.
    Io,
    /// A stream that cannot be trusted: a parse failure, or a reply of the wrong shape.
    Malformed,
    NoPrimary,
    /// The reply of `CLUSTER SLOTS` of a server that is no cluster for this connection.
    NoCluster,
    /// The server refused `INFO` to this user at the connect.
    InfoRefused,
}

const UNKNOWN_COMMAND: &str = "unknown command";
const UNKNOWN_SUBCOMMAND: &str = "unknown subcommand";

/// The words that both a failed connect and a failed request may carry.
fn said_at_either(message: &str) -> Vec<Said> {
    let mut said = Vec::new();
    if message.contains("ParseError") || message.contains("TypeError") {
        said.push(Said::Malformed);
    }
    if message.contains(NO_PRIMARY) {
        said.push(Said::NoPrimary);
    }
    if message.contains("PermissionDenied") && message.contains("'info' command") {
        said.push(Said::InfoRefused);
    }
    said
}

impl Fault {
    fn of(err: &GlideError) -> Self {
        match err {
            GlideError::Timeout(_) => Self::Timeout,
            GlideError::Connection(message) => Self::Lost(said_at_either(message)),
            GlideError::Closing(_) => Self::Closing,
            GlideError::CircuitBreaker(_) => Self::CircuitOpen,
            GlideError::Request(message) => Self::Request(Reply::of(err, message, true)),
            GlideError::ExecAbort(message) => Self::Aborted(Reply::of(err, message, false)),
            _ => Self::Other,
        }
    }

    fn says(&self, what: Said) -> bool {
        match self {
            Self::Lost(said) => said.contains(&what),
            Self::Request(reply) | Self::Aborted(reply) => reply.said.contains(&what),
            _ => false,
        }
    }
}

impl Reply {
    fn of(err: &GlideError, message: &str, request: bool) -> Self {
        let code = reply_code(err);
        let mut said = said_at_either(message);
        if !request {
            // only a connect or a single request says these
            said.retain(|what| *what == Said::Malformed);
        }
        if code.as_deref() == Some("NOPERM")
            || [NOPERM, UNKNOWN_COMMAND, UNKNOWN_SUBCOMMAND]
                .iter()
                .any(|words| message.contains(words))
        {
            said.push(Said::Denied);
        }
        let lower = message.to_ascii_lowercase();
        if lower.contains("unknown command 'multi'") || lower.contains("unknown command 'exec'") {
            said.push(Said::NoTransactions);
        }
        // GLIDE words the server error as `... - ReadOnly: You can't write ...`; a raw reply or the reason of an
        // aborted transaction keeps the server code `READONLY`
        if message.contains("ReadOnly:") || message.contains("READONLY") {
            said.push(Said::ReadOnly);
        }
        if request && message.contains("IoError") {
            said.push(Said::Io);
        }
        let text = without_address(message);
        if request
            && code.is_some()
            && (text.to_ascii_uppercase().contains("CLUSTER")
                || text.contains("command is not allowed"))
        {
            said.push(Said::NoCluster);
        }
        Self { code, said }
    }
}

impl ServerReply {
    pub(super) fn of(code: &str, detail: Option<&str>) -> Self {
        let detail = detail.unwrap_or_default();
        match code {
            "WRONGTYPE" => Self::WrongType,
            NOPERM => Self::Denied,
            _ if detail.contains(UNKNOWN_COMMAND) || detail.contains(UNKNOWN_SUBCOMMAND) => {
                Self::Denied
            }
            _ => Self::Other,
        }
    }
}

const NOPERM: &str = "NOPERM";

/// How the text of a refused connection starts (the `io::Error` text): what [`classify_check`] reads as refused.
const REFUSED: &str = "Connection refused";

/// The error of a node that takes no connection: [`classify_check`] classes it [`Class::Refused`].
pub(super) fn refused_connection() -> GlideError {
    GlideError::Connection(REFUSED.to_owned())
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
    Fault::of(err).says(Said::NoPrimary)
}

/// The [`StoreError`] of a client error.
///
/// A `READONLY` reply (a write sent to a replica, also as the reason of an
/// aborted `MULTI`/`EXEC`) is [`StoreError::ReadOnly`]: a fault of the configuration that a retry cannot cure.
/// Semaphore treats `READONLY` the same way (`exporter/kvusage` judge: the exporter stops writing and says so once).
#[must_use]
pub fn classify(err: &GlideError) -> StoreError {
    let fault = Fault::of(err);
    match fault {
        Fault::Request(ref reply) | Fault::Aborted(ref reply) => {
            if reply.said.contains(&Said::ReadOnly) {
                StoreError::ReadOnly
            } else if reply.said.contains(&Said::Io) {
                // a lazy client that cannot reach the store words it as a request error with the I/O error in the text
                StoreError::Unavailable
            } else if reply.code.as_deref() == Some("WRONGTYPE") {
                StoreError::WrongType
            } else {
                StoreError::Protocol
            }
        }
        Fault::Timeout | Fault::Lost(_) | Fault::Closing | Fault::CircuitOpen => {
            StoreError::Unavailable
        }
        Fault::Other => StoreError::Protocol,
    }
}

/// Is the error a stream that cannot be trusted (semaphore `isMalformed`)?
///
/// It is neither an error reply of the server nor the end of the connection. GLIDE words a parse failure as a connection error with `ParseError` in its text, and a
/// reply it cannot turn into the shape of its command as a request error with `TypeError`. On a cluster it words a
/// parse failure as a lost connection, so only the second kind is seen there.
fn is_malformed(err: &GlideError) -> bool {
    Fault::of(err).says(Said::Malformed)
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
    /// Is the reply of `CLUSTER SLOTS` the one of a server that is no cluster for this connection (semaphore falls
    /// back to one client on a text that holds `CLUSTER` or says the command is not allowed)? A transport error is not.
    pub(super) fn says_no_cluster(err: &GlideError) -> bool {
        Fault::of(err).says(Said::NoCluster)
    }

    /// Did the server refuse `INFO` to this user at the connect?
    pub(super) fn is_info_refused(err: &GlideError) -> bool {
        Fault::of(err).says(Said::InfoRefused)
    }

    /// Does the error say that the user may not run a command (semaphore `valkeysegment.isDenied`)?
    ///
    /// A `NOPERM`, a command or subcommand the server does not know, or an `EXEC` aborted because of a `NOPERM`. No other error says anything of
    /// the permissions of the user.
    pub(super) fn is_denied(err: &GlideError) -> bool {
        matches!(Fault::of(err), Fault::Request(reply) | Fault::Aborted(reply) if reply.said.contains(&Said::Denied))
    }

    /// Does the error refuse `MULTI` or `EXEC` themselves?
    ///
    /// Semaphore reads the denial only from the replies of `MULTI` and
    /// `EXEC` (`transport.go` `transaction`); a refused queued command (a lookup command the user may not run) is that
    /// lookup's error. GLIDE hands over the first error reply of the transaction, so the command the text names tells which
    /// reply it was.
    pub(super) fn is_transaction_denied(err: &GlideError) -> bool {
        if !Self::is_denied(err) {
            return false;
        }
        named_command(err.message()).map_or_else(
            || Fault::of(err).says(Said::NoTransactions),
            |name| matches!(name.as_str(), "multi" | "exec"),
        )
    }

    /// Does the error refuse what names the server in a scan page (`MULTI`, `EXEC` or `INFO`)? A refusal of the
    /// scan itself, or of its key, says nothing of them.
    pub(super) fn is_check_denied(err: &GlideError) -> bool {
        Self::is_denied(err)
            && named_command(err.message())
                .or_else(|| unknown_command(err.message()))
                .map_or_else(
                    || Fault::of(err).says(Said::NoTransactions),
                    |name| matches!(name.as_str(), "multi" | "exec" | "info"),
                )
    }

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

/// The command of a server that does not know it: named after the words, not before.
fn unknown_command(message: &str) -> Option<String> {
    let lower = message.to_ascii_lowercase();
    let (_, after) = lower.split_once("unknown command '")?;
    after.split_once('\'').map(|(name, _)| name.to_owned())
}

/// Go `refusedForGood`.
fn refused_for_good(code: &str) -> bool {
    matches!(code, NOPERM | "WRONGTYPE" | "ERR")
}

/// The [`WriteError`] of a single server error reply returned inside a non-throwing pipeline.
pub(super) fn classify_server_error(code: &str, details: Option<&str>) -> WriteError {
    if code == "READONLY" {
        WriteError::ReadOnly
    } else if refused_for_good(code) {
        WriteError::Refused {
            code: code.to_owned(),
            command: details.and_then(named_command),
        }
    } else {
        WriteError::Owed
    }
}

/// The [`WriteError`] of a client error: the one table of the reply codes (Go `judge`, `refusedForGood`,
/// `readOnlyVerdict`).
#[must_use]
pub fn classify_write(err: &GlideError) -> WriteError {
    match Fault::of(err) {
        Fault::Request(reply) | Fault::Aborted(reply) => match reply.code {
            Some(code) if code == "READONLY" => WriteError::ReadOnly,
            Some(code) if refused_for_good(&code) => WriteError::Refused {
                code,
                command: named_command(err.message()),
            },
            _ if reply.said.contains(&Said::ReadOnly) => WriteError::ReadOnly,
            _ => WriteError::Owed,
        },
        Fault::Timeout | Fault::Lost(_) | Fault::Closing => WriteError::Lost,
        Fault::CircuitOpen | Fault::Other => WriteError::Owed,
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
/// as `timed out` and nothing more, so a `timeout` here is refined by the relay's own dial (`ValkeyStore::probe`, [`Dial`](crate::Dial)).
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
    } else if message.starts_with(REFUSED) {
        Class::Refused
    } else if message.starts_with("failed to lookup address") {
        Class::Dns
    } else if message.trim_end() == "timed out" || message.starts_with("Connection timed out") {
        Class::Timeout
    } else {
        Class::Other
    }
}
