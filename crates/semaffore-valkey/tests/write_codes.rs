//! The reply codes of GLIDE error texts: one table, from the texts as GLIDE 0.10 words them.
//!
//! The NOPERM, WRONGTYPE, ERR and READONLY texts were captured from a real Valkey 9.1 (the emulator row
//! `write_errors_are_classified_by_the_reply_code_of_a_real_server` pins them to the server); the others are literals
//! in the same wording, because a test cannot provoke them. Semaphore reads the code word of the reply text
//! (`replycode.Of`); GLIDE keeps it only in the word of its error kind or as the first word of an unknown code.

use rstest::rstest;
use semaffore_valkey::{GlideError, WriteError, classify_write, reply_code};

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
fn the_reply_code_and_the_verdict_of_each_text(
    #[case] err: GlideError,
    #[case] code: Option<&str>,
    #[case] verdict: WriteError,
) {
    assert_eq!(
        (reply_code(&err).as_deref(), classify_write(&err)),
        (code, verdict)
    );
}
