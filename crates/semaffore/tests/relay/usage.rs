//! What the OFREP routes count into the usage ledger, through the real routes and a recording sink: the rules of
//! semaphore `handler/ofrep/evaluate.go` (`countUsage` on a single answer, `noteBulk` on a bulk answer,
//! `noteNotModified` on a 304) and of `usage/ledger.go` (`Set.Count`: a flag the set does not hold is not usage).

use std::sync::Arc;

use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::usage::UsageLedger;
use semaffore_http::server::Settings;
use semaffore_testhelpers::{ManualWaiter, MemoryUsageSink};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::{Rig, TENANT, decode, standard_files};

async fn rig_with(ledger: &Arc<UsageLedger>) -> Rig {
    let mut prepared = Box::pin(Rig::prepare(&standard_files(), "")).await;
    let settings = Settings {
        usage: Some(Arc::clone(ledger)),
        ..(*prepared.state.settings).clone()
    };
    prepared.state.settings = Arc::new(settings);
    Box::pin(prepared.loader.pass()).await;
    prepared.serve().await
}

async fn post(
    rig: &Rig,
    path: &str,
    body: &str,
    none_match: Option<&str>,
) -> (u16, Option<String>) {
    let mut request = rig
        .client
        .post(rig.url(path))
        .header("X-API-Key", decode(TENANT))
        .header("Content-Type", "application/json")
        .body(body.to_owned());
    if let Some(tag) = none_match {
        request = request.header("If-None-Match", tag);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let tag = response
        .headers()
        .get("etag")
        .map(|v| v.to_str().unwrap().to_owned());
    (status, tag)
}

const CONTEXT: &str = r#"{"context":{"targetingKey":"someone"}}"#;

#[tokio::test]
async fn single_bulk_and_not_modified_answers_count_as_semaphore_does() {
    let ledger = Arc::new(UsageLedger::new());
    let rig = Box::pin(rig_with(&ledger)).await;
    // single: an answer, a disabled flag and an unknown flag (not usage)
    for _ in 0..3 {
        assert_eq!(
            post(&rig, "/ofrep/v1/evaluate/flags/bool-flag", CONTEXT, None)
                .await
                .0,
            200
        );
    }
    assert_eq!(
        post(
            &rig,
            "/ofrep/v1/evaluate/flags/disabled-flag",
            CONTEXT,
            None
        )
        .await
        .0,
        200
    );
    assert_eq!(
        post(&rig, "/ofrep/v1/evaluate/flags/no-such-flag", CONTEXT, None)
            .await
            .0,
        404
    );
    // bulk of two flags, a repeated name in the list counts once, an unknown one not at all
    let listed = r#"{"context":{"targetingKey":"someone","semaphore":{"flagList":["bool-flag","string-flag","string-flag","ghost"]}}}"#;
    let (status, tag) = post(&rig, "/ofrep/v1/evaluate/flags", listed, None).await;
    assert_eq!(status, 200);
    // the same bulk again with the tag: 304, counted as the 200 it replaces
    let (status, _) = post(&rig, "/ofrep/v1/evaluate/flags", listed, tag.as_deref()).await;
    assert_eq!(status, 304);
    let sink = Arc::new(MemoryUsageSink::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<MemoryUsageSink>::clone(&sink),
        FlushSettings::default(),
    );
    flusher.flush(&ManualWaiter::new()).await;
    let totals = sink.totals();
    let count = |flag: &str| totals.get(&("tenant".to_owned(), flag.to_owned())).copied();
    assert_eq!(count("bool-flag"), Some(3 + 2), "3 single, bulk, 304");
    assert_eq!(
        count("string-flag"),
        Some(2),
        "bulk, 304: a repeated name counts once"
    );
    assert_eq!(
        count("disabled-flag"),
        Some(1),
        "a disabled flag is held, so it is used"
    );
    assert_eq!(count("no-such-flag"), None);
    assert_eq!(count("ghost"), None);
    assert_eq!(count("number-flag"), None, "not in the list");
    // a bulk with no list is the whole set, once per flag
    let (status, _) = post(&rig, "/ofrep/v1/evaluate/flags", CONTEXT, None).await;
    assert_eq!(status, 200);
    flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(
        sink.totals()
            .get(&("tenant".to_owned(), "number-flag".to_owned()))
            .copied(),
        Some(1)
    );
    rig.stop().await;
}

async fn flush(flusher: &Flusher) {
    flusher.flush(&ManualWaiter::new()).await;
}

fn flusher_of(ledger: &Arc<UsageLedger>) -> (Flusher, Arc<MemoryUsageSink>) {
    let sink = Arc::new(MemoryUsageSink::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(ledger),
        Arc::<MemoryUsageSink>::clone(&sink),
        FlushSettings::default(),
    );
    (flusher, sink)
}

fn held_flags(rig: &Rig) -> usize {
    rig.registry.load().sets().map(|set| set.flags.len()).sum()
}

fn total(sink: &MemoryUsageSink, set: &str, flag: &str) -> i64 {
    let key = (set.to_owned(), flag.to_owned());
    sink.totals().get(&key).copied().unwrap_or(0)
}

/// The counters are made when a flag set is loaded: no request registers any, and a whole-set answer and its 304
/// count each flag once each.
#[tokio::test]
async fn the_counters_are_made_at_load_and_a_whole_set_answer_counts_every_flag() {
    let ledger = Arc::new(UsageLedger::new());
    let mut rig = Box::pin(rig_with(&ledger)).await;
    let flags = held_flags(&rig);
    assert_eq!((ledger.registrations(), ledger.counters()), (1, flags));

    let (status, tag) = post(&rig, "/ofrep/v1/evaluate/flags", CONTEXT, None).await;
    assert_eq!(status, 200);
    let (status, _) = post(&rig, "/ofrep/v1/evaluate/flags", CONTEXT, tag.as_deref()).await;
    assert_eq!(status, 304);
    Box::pin(rig.loader.pass()).await;
    assert_eq!(
        ledger.registrations(),
        1,
        "neither a request nor a pass that changes nothing registers"
    );

    let (flusher, sink) = flusher_of(&ledger);
    flush(&flusher).await;
    let totals = sink.totals();
    assert_eq!(totals.len(), flags);
    assert!(totals.values().all(|count| *count == 2), "{totals:?}");
    rig.stop().await;
}

/// semaphore `Drain` and `retire`: the last counts of a removed flag, and of a removed flag set, are exported; their
/// counters go after one whole window without use.
#[tokio::test]
async fn the_counters_of_removed_flags_and_flag_sets_are_exported_and_then_dropped() {
    let ledger = Arc::new(UsageLedger::new());
    let mut rig = Box::pin(rig_with(&ledger)).await;
    let flags = held_flags(&rig);
    assert_eq!(
        post(&rig, "/ofrep/v1/evaluate/flags", CONTEXT, None)
            .await
            .0,
        200
    );
    let without = super::FLAGS_A.replace("string-flag:", "renamed-flag:");
    std::fs::write(rig.dir.path().join("flags-a.yaml"), without).unwrap();
    Box::pin(rig.loader.pass()).await;
    assert_eq!(
        ledger.counters(),
        flags + 1,
        "the removed one is not drained yet"
    );

    let (flusher, sink) = flusher_of(&ledger);
    flush(&flusher).await;
    assert_eq!(total(&sink, "tenant", "string-flag"), 1);
    flush(&flusher).await;
    flush(&flusher).await;
    assert_eq!(ledger.counters(), flags, "the removed flag is gone");

    assert_eq!(
        post(&rig, "/ofrep/v1/evaluate/flags", CONTEXT, None)
            .await
            .0,
        200
    );
    std::fs::remove_file(rig.dir.path().join("flagsets/tenant.yaml")).unwrap();
    Box::pin(rig.loader.pass()).await;
    assert_eq!(held_flags(&rig), 0, "the flag set is removed");
    flush(&flusher).await;
    assert_eq!(total(&sink, "tenant", "renamed-flag"), 1);
    assert_eq!(total(&sink, "tenant", "bool-flag"), 2);
    flush(&flusher).await;
    flush(&flusher).await;
    assert_eq!(ledger.counters(), 0);
    rig.stop().await;
}

/// A request that holds the flag set of before a reload counts into it: nothing is lost, however many drains happen in
/// between. The request is held at its body, which the relay asks for after it has resolved its flag set.
#[tokio::test]
async fn a_count_made_across_a_reload_is_not_lost() {
    let ledger = Arc::new(UsageLedger::new());
    let mut rig = Box::pin(rig_with(&ledger)).await;
    let address = rig.base.trim_start_matches("http://").to_owned();
    let mut socket = TcpStream::connect(&address).await.unwrap();
    let head = format!(
        "POST /ofrep/v1/evaluate/flags HTTP/1.1\r\nHost: {address}\r\nX-API-Key: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
        decode(TENANT),
        CONTEXT.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    let mut read = [0_u8; 25];
    socket.read_exact(&mut read).await.unwrap();
    assert_eq!(&read, b"HTTP/1.1 100 Continue\r\n\r\n");

    let without = super::FLAGS_A.replace("string-flag:", "renamed-flag:");
    std::fs::write(rig.dir.path().join("flags-a.yaml"), without).unwrap();
    Box::pin(rig.loader.pass()).await;
    let (flusher, sink) = flusher_of(&ledger);
    for _ in 0..3 {
        flush(&flusher).await;
    }

    socket.write_all(CONTEXT.as_bytes()).await.unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    flush(&flusher).await;
    assert_eq!(total(&sink, "tenant", "string-flag"), 1);
    assert_eq!(total(&sink, "tenant", "bool-flag"), 1);
    rig.stop().await;
}
