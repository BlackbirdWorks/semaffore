//! What the OFREP routes count into the usage ledger, through the real routes and a recording sink: the rules of
//! semaphore `handler/ofrep/evaluate.go` (`countUsage` on a single answer, `noteBulk` on a bulk answer,
//! `noteNotModified` on a 304) and of `usage/ledger.go` (`Set.Count`: a flag the set does not hold is not usage).

use std::sync::Arc;

use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::usage::UsageLedger;
use semaffore_http::server::Settings;
use semaffore_testhelpers::{ManualWaiter, MemoryUsageSink};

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
        sink.clone(),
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
