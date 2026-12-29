//! The start check of a store: what it probes and the class it gives.

use crate::{
    META_DEFS, Rotation, Server, announce, connect, seg, segments, self_signed_material, serve_tls,
    signed_material, state, tls_server,
};
use rstest::rstest;
use semaffore_core::{
    Check, Class, ProbePlan, ProbeSegment, SegmentSetup, SnapshotProbe, Store, StoreError,
    SystemTicker, TlsFault, Trace, default_key,
};
use semaffore_rules::SegmentState;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use semaffore_valkey::{GlideError, GlideOptions, slot_of};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// A password built at run time, never a literal.
fn runtime_password(tag: &str) -> String {
    format!("{tag}-{}-{}", std::process::id(), free_port())
}

const NO_TRANSACTION: Check = Check::Failed(
    Class::Other,
    "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
);

fn probed_lookup() -> ProbeSegment {
    seg("lookup", "k:lookup", false, None)
}

/// A snapshot with a declared version key.
fn probed_snapshot() -> ProbeSegment {
    seg("snap", "k:snap", true, Some("k:snap:version"))
}

/// Go `Provider.Init`: each probed command has its own consequence. A command the user may not run is
/// `ClassPermission` (final under `wait`), and the one `MULTI` probe runs only when a lookup command exists.
#[rstest]
#[case::all_allowed(&[], "", vec![probed_lookup(), probed_snapshot()], Check::Passed)]
#[case::no_smismember_with_a_set_lookup(
    &["-smismember"],
    "",
    vec![probed_lookup()],
    Check::Failed(Class::Permission, "SMISMEMBER")
)]
#[case::no_sscan_with_a_snapshot(
    &["-sscan"],
    "",
    vec![probed_snapshot()],
    Check::Failed(Class::Permission, "SSCAN")
)]
#[case::no_sscan_with_no_snapshot(&["-sscan"], "", vec![probed_lookup()], Check::Passed)]
#[case::no_get_with_a_declared_version_key(
    &["-get"],
    "",
    vec![probed_snapshot()],
    Check::Failed(Class::Permission, "GET")
)]
#[case::no_get_with_no_declared_version_key(
    &["-get"],
    "",
    vec![seg("snap", "k:snap", true, None)],
    Check::Passed
)]
#[case::explicit_atomic_no_multi_a_lookup(
    &["-multi", "-exec"],
    ", atomic: true",
    vec![probed_lookup()],
    NO_TRANSACTION
)]
#[case::unset_atomic_no_multi_the_mode_goes_off(
    &["-multi", "-exec"],
    "",
    vec![probed_lookup()],
    Check::Passed
)]
// Go probes the set key of a snapshot as a lookup too
#[case::explicit_atomic_no_multi_a_snapshot(
    &["-multi", "-exec"],
    ", atomic: true",
    vec![probed_snapshot()],
    NO_TRANSACTION
)]
#[tokio::test]
async fn the_start_check_probes_the_commands_the_declared_segments_need(
    #[case] denied: &[&str],
    #[case] extra: &str,
    #[case] segments: Vec<ProbeSegment>,
    #[case] want: Check,
) {
    let server = Server::start("probe-table").await;
    for command in denied {
        server.cli(&["ACL", "SETUSER", "default", command]);
    }
    let store = server.store_with(extra).await;
    store.declare(&ProbePlan::of(&segments));
    assert_eq!(store.probe().await, want);
}

fn held_lookup() -> ProbeSegment {
    ProbeSegment {
        hold: true,
        ..probed_lookup()
    }
}

/// semaphore asks for neither `SCARD` nor the `SSCAN` of a held lookup set, so a refusal of them passes the check with
/// one warning for the connection; the set of a snapshot is asked as a lookup set too (`SMISMEMBER`), as by semaphore.
#[rstest]
#[case::no_scard_with_a_held_lookup_set(&["-scard"], held_lookup(), Check::Passed, Some("commands=\"SCARD\""))]
#[case::no_sscan_with_a_held_lookup_set(&["-sscan"], held_lookup(), Check::Passed, Some("commands=\"SSCAN\""))]
#[case::neither_with_a_held_lookup_set(
    &["-scard", "-sscan"],
    held_lookup(),
    Check::Passed,
    Some("commands=\"SCARD and SSCAN\"")
)]
#[case::no_scard_with_a_lookup_set_that_is_not_held(&["-scard"], probed_lookup(), Check::Passed, None)]
#[case::no_scard_with_a_snapshot(&["-scard"], probed_snapshot(), Check::Passed, None)]
#[case::no_smismember_with_a_snapshot(
    &["-smismember"],
    probed_snapshot(),
    Check::Failed(Class::Permission, "SMISMEMBER"),
    None
)]
#[tokio::test]
async fn the_start_check_warns_about_a_held_set_and_asks_a_snapshot_as_go_does(
    #[case] denied: &[&str],
    #[case] segment: ProbeSegment,
    #[case] want: Check,
    #[case] warned: Option<&str>,
) {
    let log = capture_logs();
    let server = Server::start("probe-held").await;
    for command in denied {
        server.cli(&["ACL", "SETUSER", "default", command]);
    }
    let store = server.store().await;
    store.declare(&ProbePlan::of(&[segment]));
    assert_eq!(store.probe().await, want);
    assert_eq!(store.probe().await, want, "again");
    let warnings = log.lines_with("holding a lookup set in memory needs");
    assert_eq!(warnings, usize::from(warned.is_some()));
    if let Some(commands) = warned {
        assert_eq!(log.lines_with(commands), 1);
    }
}

/// How often the server refused `command`, from its `ACL LOG`.
fn refusals(server: &Server, command: &str) -> u64 {
    let text = server.cli(&["ACL", "LOG", "128"]);
    let mut lines = text.lines();
    let (mut count, mut total) = (0_u64, 0_u64);
    while let Some(line) = lines.next() {
        match line {
            "count" => count = lines.next().and_then(|n| n.parse().ok()).unwrap_or(0),
            "object" if lines.next() == Some(command) => total = total.saturating_add(count),
            _ => {}
        }
    }
    total
}

/// A user with `SMISMEMBER` and without `SCARD` and `SSCAN` on a held lookup set: the check of the watcher passes and
/// is not asked again, so each command is refused once however many check intervals pass, and lookups are answered,
/// also after a round of the holder, whose refused `SCARD` is counted and ends it before any `SSCAN`.
#[tokio::test]
async fn a_held_set_the_user_may_not_read_whole_is_refused_once_over_many_check_intervals() {
    let server = Server::start("probe-acl-log").await;
    let password = runtime_password("acl-log");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, &password).unwrap();
    let key = default_key("", "big", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let secret = format!(">{password}");
    let acl = [
        "ACL",
        "SETUSER",
        "narrow",
        "on",
        &secret,
        "~*",
        "-@all",
        "+ping",
        "+multi",
        "+exec",
        "+smismember",
    ];
    assert_eq!(server.cli(&acl), "OK");
    let store = server
        .store_with(&format!(
            ", username: narrow, password: {{fromFile: \"{}\"}}",
            file.display()
        ))
        .await;
    assert!(store.wait_up(test_timeout()).await);
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("v".to_owned(), store);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let document = Arc::new(
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
            "segments:\n  - {name: big, connection: v, mode: lookup}\n",
        ))
        .unwrap(),
    );
    let segments = semaffore_testhelpers::checked_by_file(
        setup.build(&document.segments),
        &setup,
        [&document],
    );
    segments.declare_uses();
    let log = capture_logs();
    // the time of the watcher is the sum of its ticks: ten intervals of the check
    for second in 0..10 {
        let now = Duration::from_secs(second);
        let _due = segments.watch_due("v", now, &mut |_| Duration::ZERO);
        let checks = segments.watch_probe("v", now);
        assert_eq!(segments.ask_store("v", checks, None).await, Vec::new());
    }
    assert!(!segments.needs_probe("v"), "the check passed");
    assert_eq!(refusals(&server, "scard"), 1);
    assert_eq!(refusals(&server, "sscan"), 1);
    assert_eq!(log.lines_with("holding a lookup set in memory needs"), 1);
    // one round of the holder: its count is refused, so no scan follows and no set is held
    assert_eq!(
        semaffore_testhelpers::refresh_held(&segments, None).await,
        1
    );
    assert_eq!(refusals(&server, "scard"), 2);
    assert_eq!(refusals(&server, "sscan"), 1);
    assert_eq!(
        state(&segments, "big", "alice").await.0,
        SegmentState::Member
    );
}

/// No lookup command in the plan: no `MULTI` probe (`probeTransaction`: `len(cmds) == 0`).
#[tokio::test]
async fn the_transaction_probe_runs_only_with_a_lookup_command() {
    let server = Server::start("probe-no-lookup").await;
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    let store = server.store_with(", atomic: true").await;
    store.declare(&ProbePlan {
        snapshots: vec![SnapshotProbe::Scan("k:snap".to_owned())],
        ..ProbePlan::default()
    });
    assert_eq!(store.probe().await, Check::Passed);
    store.declare(&ProbePlan {
        sets: vec![("k:set".to_owned(), false)],
        ..ProbePlan::default()
    });
    assert!(matches!(
        store.probe().await,
        Check::Failed(Class::Other, _)
    ));
    assert!(
        store.transaction_enabled(),
        "an explicit atomic never falls back"
    );
}

/// `atomic` unset: the probe only selects the mode, with one warning, and the check passes.
#[tokio::test]
async fn the_start_check_turns_the_transaction_off_with_one_warning_when_atomic_is_unset() {
    let server = Server::start("probe-plain").await;
    let log = capture_logs();
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    let store = server.store().await;
    store.declare(&ProbePlan::of(&[seg("lookup", "k:lookup", false, None)]));
    assert_eq!(store.probe().await, Check::Passed);
    assert_eq!(store.probe().await, Check::Passed);
    assert!(!store.transaction_enabled());
    assert_eq!(
        log.lines_with("MULTI or EXEC permission"),
        1,
        "{}",
        log.text()
    );
}

/// A connection no segment uses is not checked past `PING`: `NotUsed`, which waiting cures.
#[tokio::test]
async fn a_connection_that_no_segment_uses_is_not_used() {
    let server = Server::start("probe-unused").await;
    let store = server.store().await;
    assert_eq!(store.probe().await, Check::Failed(Class::NotUsed, ""));
}

/// A refused login ends `startup: wait` at once (`ErrCredentials`): the wrong password and no password at all.
#[tokio::test]
async fn the_start_check_classifies_a_refused_login_as_auth() {
    let password = runtime_password("auth");
    let port = free_port();
    let server = Server::start_with("probe-auth", port, &[], &[]).await;
    server.cli(&["CONFIG", "SET", "requirepass", &password]);
    let dir = tempfile::tempdir().unwrap();
    let wrong = dir.path().join("wrong");
    std::fs::write(&wrong, format!("{password}-wrong")).unwrap();
    let wrong_pw = server
        .store_with(&format!(
            ", password: {{fromFile: \"{}\"}}",
            wrong.display()
        ))
        .await;
    let none = server.store().await;
    let right = dir.path().join("right");
    std::fs::write(&right, &password).unwrap();
    let right_pw = server
        .store_with(&format!(
            ", password: {{fromFile: \"{}\"}}",
            right.display()
        ))
        .await;
    let got = (
        wrong_pw.probe().await,
        none.probe().await,
        right_pw.probe().await,
    );
    assert_eq!(
        got,
        (
            Check::Failed(Class::Auth, ""),
            Check::Failed(Class::Auth, ""),
            Check::Failed(Class::NotUsed, ""),
        ),
        "wrong password, no password, right password"
    );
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
fn the_classifier_is_not_steered_by_the_host_name(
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
fn the_classifier_decides_by_kind_and_not_by_words_in_the_address(
    #[case] err: GlideError,
    #[case] want: Class,
) {
    assert_eq!(semaffore_valkey::classify_check(&err), want);
}

/// A listener that accepts connections and never answers (the port is read back from the bound listener).
async fn silent_listener() -> (u16, tokio::task::JoinHandle<()>) {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = silent.accept().await {
            // the connection stays open and unanswered
            tokio::spawn(async move {
                let _held = stream;
                std::future::pending::<()>().await;
            });
        }
    });
    (port, task)
}

/// What the start check is pointed at.
#[derive(Clone, Copy)]
enum Target {
    Closed,
    Named(&'static str),
    Silent,
    Plain,
    Locked,
    Denied,
    Tls,
}

/// What holds a target up.
#[derive(Default)]
struct Held {
    server: Option<Server>,
    dir: Option<tempfile::TempDir>,
    silent: Option<tokio::task::JoinHandle<()>>,
}

/// The address of a target, and `extra` with `WRONG` replaced by a file that holds a wrong password.
async fn aim(target: Target, extra: &str) -> (Held, String, String) {
    let mut held = Held::default();
    let mut extra = extra.to_owned();
    let address = match target {
        Target::Closed => format!("127.0.0.1:{}", free_port()),
        Target::Named(name) => name.to_owned(),
        Target::Silent => {
            let (port, task) = silent_listener().await;
            held.silent = Some(task);
            format!("127.0.0.1:{port}")
        }
        Target::Plain | Target::Locked | Target::Denied => {
            let server = Server::start("class").await;
            let address = server.address();
            if matches!(target, Target::Locked) {
                let secret = runtime_password("class");
                server.cli(&["CONFIG", "SET", "requirepass", &secret]);
                let dir = tempfile::tempdir().unwrap();
                let wrong = dir.path().join("wrong");
                std::fs::write(&wrong, format!("{secret}-wrong")).unwrap();
                extra = extra.replace("WRONG", &wrong.display().to_string());
                held.dir = Some(dir);
            }
            if matches!(target, Target::Denied) {
                server.cli(&["ACL", "SETUSER", "default", "-smismember"]);
            }
            held.server = Some(server);
            address
        }
        Target::Tls => {
            let (dir, server) = tls_server("class-tls").await;
            let address = server.address();
            held.server = Some(server);
            held.dir = Some(dir);
            address
        }
    };
    (held, address, extra)
}

/// The class of the REAL errors of the client against real servers and a real closed port, as the start check gives
/// them (Go: `ClassRefused` from `syscall.ECONNREFUSED`, `ClassDNS` from `*net.DNSError`, `ClassTLS` from
/// `tls.RecordHeaderError` and x509 errors, `ClassTimeout` from a deadline, `ClassAuth` and `ClassPermission` from
/// `OfReplyCode`). GLIDE reports a refused port, an unknown name and a failed handshake alike as `timed out`, so
/// those classes come from the relay's own dial by error kind. The raw error text is in the failure message only.
#[rstest]
#[case::a_closed_port(Target::Closed, "", Check::Failed(Class::Refused, ""))]
#[case::an_unknown_name(
    Target::Named("nohost.invalid:6379"),
    "",
    Check::Failed(Class::Dns, "")
)]
#[case::an_unknown_hostile_name(
    Target::Named("tls-cache.invalid:6379"),
    "",
    Check::Failed(Class::Dns, "")
)]
#[case::a_server_that_accepts_and_never_answers(
    Target::Silent,
    "",
    Check::Failed(Class::Timeout, "")
)]
#[case::an_untrusted_certificate(
    Target::Tls,
    ", tls: {enable: true}",
    Check::Failed(Class::Tls(TlsFault::UnknownIssuer), "")
)]
// the plaintext server waits for the end of a line the ClientHello does not have and answers nothing, so Go's
// handshake ends at its deadline too: `timeout`, not `tls`
#[case::tls_against_a_plaintext_server(
    Target::Plain,
    ", tls: {enable: true}",
    Check::Failed(Class::Timeout, "")
)]
#[case::tls_against_a_server_that_never_answers(
    Target::Silent,
    ", tls: {enable: true}",
    Check::Failed(Class::Timeout, "")
)]
#[case::a_wrong_password(
    Target::Locked,
    ", password: {fromFile: \"WRONG\"}",
    Check::Failed(Class::Auth, "")
)]
#[case::no_password(Target::Locked, "", Check::Failed(Class::Auth, ""))]
#[case::a_probe_command_the_acl_denies(
    Target::Denied,
    "",
    Check::Failed(Class::Permission, "SMISMEMBER")
)]
#[tokio::test]
async fn the_start_check_classes_of_real_errors(
    #[case] target: Target,
    #[case] extra: &str,
    #[case] want: Check,
) {
    // the ACL denial is asked with the default timeouts
    let bound = match target {
        Target::Denied => "",
        _ => ", timeouts: {connect: 2s, io: 2s}",
    };
    let (held, address, extra) = aim(target, extra).await;
    let extra = format!("{bound}{extra}");
    let store = connect(&[address], &extra, &GlideOptions::default()).await;
    store.declare(&ProbePlan::of(&[probed_lookup()]));
    let got = tokio::time::timeout(Duration::from_secs(30), store.probe())
        .await
        .unwrap_or(Check::Failed(Class::Other, "the probe hung"));
    if let Some(task) = held.silent {
        task.abort();
    }
    assert_eq!(got, want);
}

/// Through the real client: a server certificate with the CA mark is refused, whether it is its own `caBundleFile` or
/// signed by the CA of the bundle. Without the mark both connect.
#[rstest]
#[case::self_signed("self-leaf", self_signed_material(false), Check::Passed)]
#[case::self_signed_with_the_ca_mark(
    "self-ca",
    self_signed_material(true),
    Check::Failed(Class::Tls(TlsFault::CaAsServer), "")
)]
#[case::signed_by_a_ca(
    "signed-leaf",
    signed_material(rcgen::IsCa::ExplicitNoCa),
    Check::Passed
)]
#[case::signed_by_a_ca_with_the_ca_mark(
    "signed-ca",
    signed_material(rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained)),
    Check::Failed(Class::Tls(TlsFault::CaAsServer), "")
)]
#[tokio::test]
async fn a_server_certificate_with_and_without_the_ca_mark(
    #[case] tag: &str,
    #[case] material: tempfile::TempDir,
    #[case] want: Check,
) {
    let (dir, server) = serve_tls(tag, material).await;
    let bundle = dir.path().join("ca.crt");
    let extra = format!(
        ", timeouts: {{connect: 2s, io: 2s}}, tls: {{enable: true, caBundleFile: \"{}\"}}",
        bundle.display()
    );
    let store = connect(&[server.address()], &extra, &GlideOptions::default()).await;
    store.declare(&ProbePlan::of(&[probed_lookup()]));
    assert_eq!(store.probe().await, want);
}

/// A store that is down is not a store that refuses: `Refused`, which waiting cures.
#[tokio::test]
async fn the_start_check_of_a_store_that_is_down_is_refused_and_cured_by_waiting() {
    let port = free_port();
    let store = connect(
        &[format!("127.0.0.1:{port}")],
        ", atomic: true",
        &GlideOptions::default(),
    )
    .await;
    let got = store.probe().await;
    let Check::Failed(class, _) = got else {
        panic!("expected a failure, got {got:?}");
    };
    assert!(class.cured_by_waiting_gated(), "{class:?}");
    assert_ne!(class, Class::Auth);
}

/// Go `Provider.Init` / `probeMeta`: the `HMGET` of the first segment that follows the metadata is sent with the other
/// probes. A user denied it passes the check, and the connection starts with the following off: its first read sends no
/// `HMGET` (one warning and the retry schedule are the ones of a refusal found later), a snapshot with no version is read in full.
#[tokio::test]
async fn the_start_check_turns_the_metadata_off_when_hmget_is_denied() {
    let server = Server::start("probe-meta").await;
    server.cli(&[
        "SADD",
        &default_key("", "a", semaffore_config::Layout::Set),
        "alice",
    ]);
    announce(&server, "a", "1");
    server.cli(&["ACL", "SETUSER", "default", "-hmget"]);
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), META_DEFS);
    segments.declare_uses();
    assert_eq!(store.probe().await, Check::Passed);
    assert_eq!(segments.follow_meta().await, 0);
    // the denial was known at the check: no read of the metadata was sent, and none followed
    assert_eq!(segments.stats().meta_reads, 0);
    assert_eq!(segments.meta_of("a"), None);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(state(&segments, "a", "alice").await.0, SegmentState::Member);
}

/// A user that may read the metadata is checked and followed as before.
#[tokio::test]
async fn the_start_check_sends_the_metadata_read_and_follows_when_it_is_allowed() {
    let server = Server::start("probe-meta-ok").await;
    server.cli(&[
        "SADD",
        &default_key("", "a", semaffore_config::Layout::Set),
        "alice",
    ]);
    announce(&server, "a", "1");
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), META_DEFS);
    segments.declare_uses();
    let before = server.calls("hmget");
    assert_eq!(store.probe().await, Check::Passed);
    assert_eq!(server.calls("hmget") - before, 1);
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.stats().meta_reads, 1);
    assert!(segments.meta_of("a").is_some());
}

#[test]
fn the_probe_commands_of_a_cluster_are_grouped_by_the_slot_of_their_key() {
    let words = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    // known slots: `foo` 12182, `bar` 5061; a hash tag decides the slot, so the two `{user1000}` keys share one
    assert_eq!(slot_of("foo"), 12182);
    assert_eq!(slot_of("bar"), 5061);
    assert_eq!(
        slot_of("{user1000}.following"),
        slot_of("{user1000}.followers")
    );
    let commands = vec![
        words(&["EXISTS", "foo"]),
        words(&["EXISTS", "{user1000}.following"]),
        words(&["SMISMEMBER", "bar", "init-probe"]),
        words(&["EXISTS", "{user1000}.followers"]),
    ];
    let groups = semaffore_valkey::slot_groups(&commands);
    let keys: Vec<Vec<&str>> = groups
        .iter()
        .map(|group| {
            group
                .iter()
                .filter_map(|words| words.get(1).map(String::as_str))
                .collect()
        })
        .collect();
    let slot_order = {
        let mut slots = vec![
            (slot_of("foo"), vec!["foo"]),
            (slot_of("bar"), vec!["bar"]),
            (
                slot_of("{user1000}.following"),
                vec!["{user1000}.following", "{user1000}.followers"],
            ),
        ];
        slots.sort_by_key(|(slot, _)| *slot);
        slots.into_iter().map(|(_, keys)| keys).collect::<Vec<_>>()
    };
    assert_eq!(keys, slot_order);
}

/// The dial spans of a store, each as `name error.type` when it ends.
#[derive(Debug, Default)]
struct DialSpans(Arc<std::sync::Mutex<Vec<String>>>);

impl DialSpans {
    fn ended(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

struct DialSpan {
    name: &'static str,
    class: String,
    into: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Drop for DialSpan {
    fn drop(&mut self) {
        let ended = format!("{} {}", self.name, self.class);
        self.into.lock().unwrap().push(ended);
    }
}

impl semaffore_core::Span for DialSpan {
    fn finish(&mut self, _: semaffore_core::SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, key: &'static str, value: semaffore_core::Attr) {
        if let ("error.type", semaffore_core::Attr::Str(class)) = (key, value) {
            self.class = class;
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {
        "ok".clone_into(&mut self.class);
    }
}

impl semaffore_core::Tracer for DialSpans {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &semaffore_core::ServerStart<'_>) -> Box<dyn semaffore_core::Span> {
        unreachable!("a store serves no request")
    }

    fn background(&self, _: semaffore_core::Component, _: &str) -> Box<dyn semaffore_core::Span> {
        unreachable!("no pass runs in this row")
    }

    fn dial(&self, name: &'static str) -> Option<Box<dyn semaffore_core::Span>> {
        Some(Box::new(DialSpan {
            name,
            class: String::new(),
            into: Arc::clone(&self.0),
        }))
    }
}

/// A file that is emptied before the first dial succeeded makes no client, and one warning names the setting; the
/// login the check makes to name a refused one has its own dial span.
#[tokio::test]
async fn the_first_dial_names_an_unread_password_and_the_check_login_has_a_span() {
    const UNREAD: &str = "password: the secret cannot be read or is empty";
    let log = capture_logs();
    let row = Rotation::start("first-dial").await;
    // the server does not take the password of the file yet
    row.write_file();
    let spans = Arc::new(DialSpans::default());
    let options = GlideOptions {
        dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<DialSpans>::clone(
            &spans,
        ))),
        ..GlideOptions::default()
    };
    let extra = format!(
        ", username: relay, password: {{fromFile: \"{}\"}}",
        row.file.path().display()
    );
    let store = connect(&[row.server.address()], &extra, &options).await;
    let tried = async |more: usize| {
        let from = spans.ended().len();
        wait_until(Duration::from_millis(100), async || {
            spans.ended().len() >= from + more
        })
        .await
    };
    assert!(tried(1).await, "no dial: {}", log.text());
    assert_eq!(log.lines_with(UNREAD), 0, "{}", log.text());

    std::fs::write(row.file.path(), "\n").unwrap();
    assert!(tried(3).await, "the dials stopped: {}", log.text());
    assert_eq!(log.lines_with(UNREAD), 1, "{}", log.text());

    std::fs::write(row.file.path(), &row.old).unwrap();
    assert!(store.wait_connected(test_timeout()).await);
    let set = default_key("", "s", semaffore_config::Layout::Set);
    store.declare(&ProbePlan::of(&[seg("lookup", &set, false, None)]));
    row.acl("resetpass");
    row.acl(&format!(">{}", row.new));
    row.drop_connections();
    // the call that meets the dropped connection is told just that; the next ones are only not answered
    assert!(!store.ping().await, "the dropped connection answered");
    let before = spans.ended().len();
    assert_eq!(store.probe().await, Check::Failed(Class::Auth, ""));
    assert_eq!(
        spans.ended().split_off(before),
        ["valkey.dial auth"],
        "{}",
        log.text()
    );
    row.no_password_in(&log.text());
}

/// A snapshot of a set that needs more than one scan page.
fn wide_snapshot() -> ProbeSegment {
    seg("wide", "k:wide", true, None)
}

fn held_big() -> ProbeSegment {
    ProbeSegment {
        hold: true,
        ..seg("big", "k:big", false, None)
    }
}

/// Named users with nothing but the grants their segments need: the check passes and the reads work. A snapshot needs
/// `SMISMEMBER` for the check, as by semaphore, and no `SCARD`; a held lookup set passes without `SCARD`. With neither
/// `CLIENT ID` nor `INFO` the check passes, a set of more than one scan page is read, and one warning says that its
/// pages cannot be proven to come from one server.
#[rstest]
#[case::snapshot_only("snapshot-only", &["+sscan", "+get", "+smismember"], probed_snapshot(), Some(Ok(())), false)]
#[case::snapshot_named_by_client_id("snapshot-client-id", &["+sscan", "+get", "+smismember", "+client|id"], wide_snapshot(), Some(Ok(())), true)]
#[case::snapshot_unnamed(
    "snapshot-unnamed",
    &["+sscan", "+get", "+smismember"],
    wide_snapshot(),
    Some(Ok(())),
    false
)]
#[case::lookup_no_scard("lookup-no-scard", &["+smismember", "+sscan"], held_big(), None, false)]
#[case::lookup_held("lookup-held", &["+smismember", "+sscan", "+scard", "+info"], held_big(), Some(Ok(())), true)]
#[case::snapshot_named_by_info("snapshot-info", &["+sscan", "+get", "+smismember", "+info"], wide_snapshot(), Some(Ok(())), true)]
#[tokio::test]
async fn the_start_check_passes_a_user_with_only_the_commands_its_segments_send(
    #[case] user: &str,
    #[case] grants: &[&str],
    #[case] segment: ProbeSegment,
    // what a read of the whole set gives, for the users that may scan it
    #[case] read: Option<Result<(), StoreError>>,
    // a command names the server to the user
    #[case] named: bool,
) {
    let log = capture_logs();
    let server = Server::start("probe-users").await;
    server.cli(&["SADD", "k:snap", "alice"]);
    server.cli(&["SADD", "k:big", "alice"]);
    // past the size valkey answers in one page whatever `COUNT` asks
    let members: Vec<String> = (0..20_000).map(|at| format!("m{at}")).collect();
    let mut wide = vec!["SADD", "k:wide", "alice"];
    wide.extend(members.iter().map(String::as_str));
    server.cli(&wide);
    let password = runtime_password("users");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, &password).unwrap();
    let secret = format!(">{password}");
    let mut acl = vec!["ACL", "SETUSER", user, "on", &secret, "~k:*", "-@all"];
    acl.extend(["+ping", "+multi", "+exec"]);
    acl.extend(grants);
    assert_eq!(server.cli(&acl), "OK");
    let store = server
        .store_with(&format!(
            ", username: {user}, password: {{fromFile: \"{}\"}}",
            file.display()
        ))
        .await;
    store.declare(&ProbePlan::of(std::slice::from_ref(&segment)));
    assert_eq!(store.probe().await, Check::Passed);
    let told = log.lines_with("cannot tell whether every page");
    assert_eq!(told, usize::from(!named), "{}", log.text());
    if let Some(want) = read {
        let got = store.members(&segment.key).await;
        assert_eq!(got.map(|set| assert!(set.unwrap().contains("alice"))), want);
    }
    // once for the connection, at the check or at a read
    let told = log.lines_with("cannot tell whether every page");
    assert_eq!(told, usize::from(!named), "{}", log.text());
}
