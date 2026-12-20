//! The reply codes of GLIDE error texts: one table, from the texts as GLIDE 0.10 words them.
//!
//! The NOPERM, WRONGTYPE, ERR and READONLY texts were captured from a real Valkey 9.1 (the emulator row
//! `write_errors_are_classified_by_the_reply_code_of_a_real_server` pins them to the server); the others are literals
//! in the same wording, because a test cannot provoke them. Semaphore reads the code word of the reply text
//! (`replycode.Of`); GLIDE keeps it only in the word of its error kind or as the first word of an unknown code.

use semaffore_valkey::{GlideError, WriteError, classify_write, reply_code};

const SIGNALLED: &str = "An error was signalled by the server: - ";

fn request(text: &str) -> GlideError {
    GlideError::Request(text.to_owned())
}

fn refused(code: &str, command: Option<&str>) -> WriteError {
    WriteError::Refused {
        code: code.to_owned(),
        command: command.map(str::to_owned),
    }
}

type Row = (&'static str, GlideError, Option<&'static str>, WriteError);

/// The replies that are final or that stop the flush.
fn decided() -> Vec<Row> {
    vec![
        (
            "noperm on the marker command",
            request(&format!(
                "{SIGNALLED}PermissionDenied: User u has no permissions to run the 'set' command"
            )),
            Some("NOPERM"),
            refused("NOPERM", Some("set")),
        ),
        (
            "noperm on a counter command",
            request(&format!(
                "{SIGNALLED}PermissionDenied: User u has no permissions to run the 'hincrby' command"
            )),
            Some("NOPERM"),
            refused("NOPERM", Some("hincrby")),
        ),
        (
            "noperm for a user whose name holds a quote (the server forbids spaces, not quotes)",
            request(&format!(
                "{SIGNALLED}PermissionDenied: User to-run-the-'z has no permissions to run the 'set' command"
            )),
            Some("NOPERM"),
            refused("NOPERM", Some("set")),
        ),
        (
            "noperm for a user named like the end of the text",
            request(&format!(
                "{SIGNALLED}PermissionDenied: User x'-command has no permissions to run the 'hincrby' command"
            )),
            Some("NOPERM"),
            refused("NOPERM", Some("hincrby")),
        ),
        (
            "noperm on a subcommand",
            request(&format!(
                "{SIGNALLED}PermissionDenied: User u has no permissions to run the 'config|get' command"
            )),
            Some("NOPERM"),
            refused("NOPERM", Some("config|get")),
        ),
        (
            "wrongtype",
            request("WRONGTYPE: Operation against a key holding the wrong kind of value"),
            Some("WRONGTYPE"),
            refused("WRONGTYPE", None),
        ),
        (
            "err",
            request(&format!(
                "{SIGNALLED}ResponseError: wrong number of arguments for 'hincrby' command"
            )),
            Some("ERR"),
            refused("ERR", Some("hincrby")),
        ),
        (
            "readonly",
            request(&format!(
                "{SIGNALLED}ReadOnly: You can't write against a read only replica."
            )),
            Some("READONLY"),
            WriteError::ReadOnly,
        ),
        (
            "readonly as the reason of an aborted transaction",
            GlideError::ExecAbort(
                "EXECABORT Transaction discarded because of: READONLY You can't write".to_owned(),
            ),
            Some("EXECABORT"),
            WriteError::ReadOnly,
        ),
    ]
}

/// The replies that leave the counts owed.
fn owed() -> Vec<Row> {
    vec![
        (
            "loading stays owed",
            request(&format!(
                "{SIGNALLED}BusyLoadingError: Valkey is loading the dataset in memory"
            )),
            Some("LOADING"),
            WriteError::Owed,
        ),
        (
            "masterdown stays owed",
            request(&format!(
                "{SIGNALLED}MasterDown: Link with MASTER is down and replica-serve-stale-data is set to 'no'."
            )),
            Some("MASTERDOWN"),
            WriteError::Owed,
        ),
        (
            "tryagain stays owed",
            request(&format!(
                "{SIGNALLED}TryAgain: Multiple keys request during rehashing of slot"
            )),
            Some("TRYAGAIN"),
            WriteError::Owed,
        ),
        (
            "clusterdown stays owed",
            request(&format!("{SIGNALLED}ClusterDown: The cluster is down")),
            Some("CLUSTERDOWN"),
            WriteError::Owed,
        ),
        (
            "busy stays owed",
            request(
                "BUSY: Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
            ),
            Some("BUSY"),
            WriteError::Owed,
        ),
        (
            "oom stays owed",
            request("OOM: command not allowed when used memory > 'maxmemory'."),
            Some("OOM"),
            WriteError::Owed,
        ),
        (
            "a text with no code word is never err",
            request("upstream timeout"),
            None,
            WriteError::Owed,
        ),
        (
            "a timeout is a lost answer",
            GlideError::Timeout("t".to_owned()),
            None,
            WriteError::Lost,
        ),
        (
            "a lost connection is a lost answer",
            GlideError::Connection("c".to_owned()),
            None,
            WriteError::Lost,
        ),
        (
            "an open circuit sent nothing",
            GlideError::CircuitBreaker("b".to_owned()),
            None,
            WriteError::Owed,
        ),
    ]
}

#[test]
fn the_reply_code_and_the_verdict_of_each_text() {
    for (name, err, code, verdict) in decided().into_iter().chain(owed()) {
        assert_eq!(reply_code(&err).as_deref(), code, "{name}");
        assert_eq!(classify_write(&err), verdict, "{name}");
    }
}
