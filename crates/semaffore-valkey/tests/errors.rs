//! The classes of GLIDE errors, from the texts as GLIDE 0.10 words them.
//!
//! The NOPERM, WRONGTYPE, ERR and READONLY texts were captured from a real Valkey 9.1 (the emulator row
//! `write_errors_are_classified_by_the_reply_code_of_a_real_server` pins them to the server); the others are literals
//! in the same wording, because a test cannot provoke them. Semaphore reads the code word of the reply text
//! (`replycode.Of`); GLIDE keeps it only in the word of its error kind or as the first word of an unknown code.

#![cfg(test)]

use rstest::rstest;
use semaffore_core::{Class, StoreError};
use semaffore_valkey as valkey;
use semaffore_valkey::{GlideError, WriteError};

const SIGNALLED: &str = "An error was signalled by the server: - ";

fn request(text: &str) -> GlideError {
    GlideError::Request(text.to_owned())
}

/// An error the server signalled, as GLIDE words it.
fn signalled(text: &str) -> GlideError {
    request(&format!("{SIGNALLED}{text}"))
}

fn refused(code: &str, command: Option<&str>) -> WriteError {
    WriteError::Refused {
        code: code.to_owned(),
        command: command.map(str::to_owned),
    }
}

#[rstest]
// The replies that are final or that stop the flush.
#[case::noperm_on_the_marker_command(
    signalled("PermissionDenied: User u has no permissions to run the 'set' command"),
    Some("NOPERM"),
    refused("NOPERM", Some("set"))
)]
#[case::noperm_on_a_counter_command(
    signalled("PermissionDenied: User u has no permissions to run the 'hincrby' command"),
    Some("NOPERM"),
    refused("NOPERM", Some("hincrby"))
)]
#[case::noperm_for_a_user_whose_name_holds_a_quote(
    signalled("PermissionDenied: User to-run-the-'z has no permissions to run the 'set' command"),
    Some("NOPERM"),
    refused("NOPERM", Some("set"))
)]
#[case::noperm_for_a_user_named_like_the_end_of_the_text(
    signalled("PermissionDenied: User x'-command has no permissions to run the 'hincrby' command"),
    Some("NOPERM"),
    refused("NOPERM", Some("hincrby"))
)]
#[case::noperm_on_a_subcommand(
    signalled("PermissionDenied: User u has no permissions to run the 'config|get' command"),
    Some("NOPERM"),
    refused("NOPERM", Some("config|get"))
)]
#[case::wrongtype(
    request("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    Some("WRONGTYPE"),
    refused("WRONGTYPE", None)
)]
#[case::err(
    signalled("ResponseError: wrong number of arguments for 'hincrby' command"),
    Some("ERR"),
    refused("ERR", Some("hincrby"))
)]
#[case::readonly(
    signalled("ReadOnly: You can't write against a read only replica."),
    Some("READONLY"),
    WriteError::ReadOnly
)]
#[case::readonly_as_the_reason_of_an_aborted_transaction(
    GlideError::ExecAbort("EXECABORT Transaction discarded because of: READONLY You can't write".to_owned()),
    Some("EXECABORT"),
    WriteError::ReadOnly
)]
// The replies that leave the counts owed.
#[case::loading_stays_owed(
    signalled("BusyLoadingError: Valkey is loading the dataset in memory"),
    Some("LOADING"),
    WriteError::Owed
)]
#[case::masterdown_stays_owed(
    signalled("MasterDown: Link with MASTER is down and replica-serve-stale-data is set to 'no'."),
    Some("MASTERDOWN"),
    WriteError::Owed
)]
#[case::tryagain_stays_owed(
    signalled("TryAgain: Multiple keys request during rehashing of slot"),
    Some("TRYAGAIN"),
    WriteError::Owed
)]
#[case::clusterdown_stays_owed(
    signalled("ClusterDown: The cluster is down"),
    Some("CLUSTERDOWN"),
    WriteError::Owed
)]
#[case::busy_stays_owed(
    request(
        "BUSY: Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
    ),
    Some("BUSY"),
    WriteError::Owed
)]
#[case::oom_stays_owed(
    request("OOM: command not allowed when used memory > 'maxmemory'."),
    Some("OOM"),
    WriteError::Owed
)]
#[case::a_text_with_no_code_word_is_never_err(request("upstream timeout"), None, WriteError::Owed)]
#[case::a_timeout_is_a_lost_answer(
    GlideError::Timeout("t".to_owned()),
    None,
    WriteError::Lost
)]
#[case::a_lost_connection_is_a_lost_answer(
    GlideError::Connection("c".to_owned()),
    None,
    WriteError::Lost
)]
#[case::an_open_circuit_sent_nothing(
    GlideError::CircuitBreaker("b".to_owned()),
    None,
    WriteError::Owed
)]
fn classify_write(
    #[case] err: GlideError,
    #[case] code: Option<&str>,
    #[case] verdict: WriteError,
) {
    assert_eq!(
        (
            valkey::reply_code(&err).as_deref(),
            valkey::classify_write(&err)
        ),
        (code, verdict)
    );
}

/// The store error of a reply to a lookup.
#[rstest]
#[case::readonly(
    GlideError::Request("READONLY You can't write against a read only replica.".to_owned()),
    StoreError::ReadOnly
)]
#[case::readonly_signalled(
    GlideError::Request("An error was signalled by the server: - ReadOnly: You can't write against a read only replica.".to_owned()),
    StoreError::ReadOnly
)]
#[case::readonly_aborts_a_transaction(
    GlideError::ExecAbort("EXECABORT Transaction discarded because of: READONLY You can't write against a read only replica.".to_owned()),
    StoreError::ReadOnly
)]
#[case::wrongtype(GlideError::Request("WRONGTYPE bad".to_owned()), StoreError::WrongType)]
#[case::moved(GlideError::Request("MOVED 3999 127.0.0.1:6381".to_owned()), StoreError::Protocol)]
#[case::another_abort(GlideError::ExecAbort("EXECABORT other".to_owned()), StoreError::Protocol)]
#[case::timeout(GlideError::Timeout("t".to_owned()), StoreError::Unavailable)]
#[case::lost_connection(GlideError::Connection("c".to_owned()), StoreError::Unavailable)]
fn classify(#[case] err: GlideError, #[case] want: StoreError) {
    assert_eq!(valkey::classify(&err), want);
}

#[rstest]
#[case::a_signalled_kind(signalled("MasterDown: link down"), Some("MASTERDOWN"))]
#[case::a_kind_that_is_not_known(signalled("Strange: what"), None)]
#[case::the_first_word(request("NOPERM no permissions"), Some("NOPERM"))]
#[case::a_word_in_lower_case(request("timeout while reading"), None)]
#[case::no_server_reply(GlideError::Connection("ERR lost".to_owned()), None)]
fn reply_code(#[case] err: GlideError, #[case] want: Option<&str>) {
    assert_eq!(valkey::reply_code(&err).as_deref(), want);
}

#[rstest]
#[case::at_the_connect(GlideError::Connection(valkey::NO_PRIMARY.to_owned()), true)]
#[case::with_the_first_request(
    request("Standalone connect failed - IoError: Received error: No primary node found"),
    true
)]
#[case::another_loss(GlideError::Connection("broken pipe".to_owned()), false)]
#[case::a_timeout(GlideError::Timeout("timed out".to_owned()), false)]
fn is_no_primary(#[case] err: GlideError, #[case] want: bool) {
    assert_eq!(valkey::is_no_primary(&err), want);
}

#[rstest]
#[case::the_timeout_kind(GlideError::Timeout("t".to_owned()), Class::Timeout)]
#[case::timed_out(GlideError::Connection("timed out".to_owned()), Class::Timeout)]
#[case::no_permission(request("NOPERM no permissions"), Class::Permission)]
#[case::no_auth(request("NOAUTH Authentication required."), Class::Auth)]
#[case::refused_connect(GlideError::Connection("Connection refused (os error 111)".to_owned()), Class::Refused)]
#[case::no_such_name(GlideError::Connection("failed to lookup address information".to_owned()), Class::Dns)]
#[case::anything_else(GlideError::Connection("broken pipe".to_owned()), Class::Other)]
fn classify_check(#[case] err: GlideError, #[case] want: Class) {
    assert_eq!(valkey::classify_check(&err), want);
}

/// A reply of the server says what its code says, whatever words follow.
#[rstest]
#[case::refused("Connection refused (os error 111)")]
#[case::dns("failed to lookup address information")]
#[case::auth("invalid username-password pair")]
fn classify_check_of_a_server_reply(#[case] text: &str) {
    assert_eq!(valkey::classify_check(&request(text)), Class::Other);
}

/// A host name that holds a word of another class decides nothing: every text shape with every such name.
#[rstest]
#[case::refused(
    GlideError::Connection,
    "Connection refused (os error 111) HOST:6379",
    Class::Refused
)]
#[case::wrapped_refusal(
    GlideError::Connection,
    "Standalone connect failed - IoError: Received error for address `HOST:6379`: Connection refused (os error 111)",
    Class::Refused
)]
#[case::timed_out(
    GlideError::Request,
    "Standalone connect failed - IoError: Received error for address `HOST:6379`: timed out\n",
    Class::Timeout
)]
#[case::failed_lookup(
    GlideError::Connection,
    "Standalone connect failed - IoError: Received error for address `HOST:6379`: failed to lookup address information: Name or service not known",
    Class::Dns
)]
fn classify_check_of_a_host_name(
    #[case] kind: fn(String) -> GlideError,
    #[case] text: &str,
    #[case] want: Class,
    #[values("tls-cache", "dns-01", "ssl-proxy", "noauth-db", "wrongpass")] host: &str,
) {
    let err = kind(text.replace("HOST", host));
    assert_eq!(semaffore_valkey::classify_check(&err), want);
}

/// The classifier on the TEXT shapes of the client's errors. Go (`connectcheck.Classify`) decides by error type; the
/// client gives one flattened text, so the rows pin that the decision reads the kind and the START of the message
/// and never a word inside it, nor the address the relay supplied: a host named `tls-cache`, `dns-01`, `ssl-proxy`,
/// `noauth-db` or `wrongpass` is class `refused` for a refused connection, as Go's `ECONNREFUSED` is.
#[rstest]
#[case::wrongpass(
    GlideError::Request("WRONGPASS invalid username-password pair or user is disabled.".to_owned()),
    Class::Auth
)]
#[case::noauth(
    GlideError::Request("NOAUTH Authentication required.".to_owned()),
    Class::Auth
)]
#[case::noauth_at_the_connect(
    GlideError::Request("Standalone connect failed - IoError: Received error for address `h:6379`: NOAUTH: HELLO must be called".to_owned()),
    Class::Auth
)]
#[case::noperm(
    GlideError::Request("NOPERM User u has no permissions to run the 'get' command".to_owned()),
    Class::Permission
)]
#[case::something_else(
    GlideError::Request("something else".to_owned()),
    Class::Other
)]
// the words that used to decide are only words
#[case::words_that_are_only_words(
    GlideError::Request("the tls dns ssl certificate handshake timeout".to_owned()),
    Class::Other
)]
#[case::the_timeout_kind(
    GlideError::Timeout("x".to_owned()),
    Class::Timeout
)]
fn classify_check_by_kind(#[case] err: GlideError, #[case] want: Class) {
    assert_eq!(semaffore_valkey::classify_check(&err), want);
}
