//! Parses on the blocking thread: requests during one, and a pass that is dropped during one.

use super::{
    BROKEN, KEY, Mem, Rig, STATIC_SEGMENTS, defines, defines_beta, flag_file, segments_bucket,
    segments_rig, served, value,
};
use super::{SEGMENTS_SET, SET};
use crate::TOLD;
use rstest::rstest;
use semaffore_testhelpers::capture_logs;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use tokio::sync::oneshot;

/// The one blocking thread of the runtime, taken by the test until this is dropped: a parse of the loader, which runs on
/// that thread, waits behind it.
type Held = std::sync::mpsc::Sender<()>;

/// Run `test` on a runtime with one thread for the tasks and one blocking thread.
fn with_one_blocking_thread(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(test);
}

/// Take the blocking thread, behind every job that waits for it now: dropping `previous` lets those run.
async fn hold_parses(previous: Option<Held>) -> Held {
    let (held, release) = std::sync::mpsc::channel::<()>();
    let (taken, is_taken) = oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let _ = taken.send(());
        // ends when the sender is dropped
        let _ = release.recv();
    });
    drop(previous);
    is_taken.await.unwrap();
    held
}

/// Poll `pass` once: it goes as far as it can, and whether it still waits.
async fn still_waits(pass: Pin<&mut impl Future>) -> bool {
    let mut pass = pass;
    std::future::poll_fn(|cx| Poll::Ready(pass.as_mut().poll(cx).is_pending())).await
}

/// Go parses on a goroutine that the scheduler preempts, so requests are answered while a document is parsed. The
/// runtime of this test has one thread for its tasks, and the parse is held on the blocking thread: a parse on the
/// thread of the tasks would end the pass at once.
#[rstest]
#[case::a_flag_file(("f.yaml", flag_file(2)), (Some(2), true))]
#[case::a_flag_set_file_refused_for_its_unknown_field(
    ("sets/s.yaml", format!("{SET}extra: 1\n")),
    (Some(1), true)
)]
#[case::a_segments_file(("segs.yaml", STATIC_SEGMENTS.replace("beta", "gamma")), (Some(1), false))]
fn requests_are_answered_while_a_slow_document_is_parsed(
    #[case] input: (&'static str, String),
    // the value served and whether the segment `beta` is defined, after the parse
    #[case] want: (Option<i64>, bool),
) {
    with_one_blocking_thread(async {
        let mem = segments_bucket();
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        let before = rig.loader.stats().documents_parsed;
        mem.put(input.0, &input.1);
        let held = hold_parses(None).await;
        {
            let mut pass = std::pin::pin!(rig.loader.pass());
            assert!(still_waits(pass.as_mut()).await, "no parse to hold");
            for _ in 0..3 {
                let registry = Arc::clone(&rig.registry);
                let request = tokio::spawn(async move { served(&registry, KEY, "f").await });
                assert_eq!(request.await.unwrap(), Some(1), "during the parse");
                assert!(still_waits(pass.as_mut()).await, "the parse is held");
            }
            drop(held);
            pass.await;
        }
        let got = (value(&rig, "f").await, defines_beta(&rig));
        assert_eq!(got, want);
        // the segment is renamed, not lost: a set served with no definitions fails here
        assert_eq!(defines(&rig, "gamma"), !want.1);
        let parses = rig.loader.stats().documents_parsed.saturating_sub(before);
        assert_eq!(parses, 1, "the held parse is of the changed document");
    });
}

/// A pass that is dropped while a document is parsed (its bound, or a stop) leaves the parse with the loader: the next
/// pass takes its result, or waits for it and reads the newer content.
#[rstest]
#[case::the_same_content(None, (1, 3))]
#[case::newer_content(Some(flag_file(2)), (2, 4))]
fn a_pass_dropped_during_a_parse_is_made_good_by_the_next(
    #[case] input: Option<String>,
    // the value served, and the parses started by both passes: set file, flag file and segments file
    #[case] want: (i64, usize),
) {
    with_one_blocking_thread(async {
        let mem = segments_bucket();
        let mut rig = segments_rig(&mem);
        let mut held = hold_parses(None).await;
        {
            let mut pass = std::pin::pin!(rig.loader.pass());
            assert!(still_waits(pass.as_mut()).await, "the set file");
            held = hold_parses(Some(held)).await;
            assert!(still_waits(pass.as_mut()).await, "the flag file");
        }
        // the set file and then the flag file were read: the parse of the flag file is held
        assert_eq!(mem.gets.load(Ordering::SeqCst), 2);
        assert!(rig.registry.load().resolve(KEY).is_none());
        if let Some(newer) = input {
            mem.put("f.yaml", &newer);
        }
        {
            let mut pass = std::pin::pin!(rig.loader.pass());
            assert!(still_waits(pass.as_mut()).await, "the next pass");
            drop(held);
            pass.await;
        }
        let got = (value(&rig, "f").await, rig.loader.stats().documents_parsed);
        assert_eq!(got, (Some(want.0), want.1));
    });
}

/// Drop a pass once it has asked for one object and the parse of that one is held.
async fn drop_during_the_parse(rig: &mut Rig, mem: &Mem) {
    let asked = mem.gets.load(Ordering::SeqCst);
    let held = hold_parses(None).await;
    {
        let pass = std::pin::pin!(rig.loader.pass());
        assert!(still_waits(pass).await, "no parse to hold");
    }
    assert_eq!(mem.gets.load(Ordering::SeqCst), asked.saturating_add(1));
    drop(held);
}

/// An object changes, the pass that reads the new content is dropped, and the object goes back to the version that was
/// refused: the refusal is still reported, and nothing is said to have recovered.
#[rstest]
#[case::a_flag_file(("f.yaml", flag_file(2)))]
#[case::a_flag_set_file(("sets/s.yaml", format!("{SEGMENTS_SET}extra: 1\n")))]
fn a_refusal_is_still_reported_after_a_dropped_pass(#[case] input: (&'static str, String)) {
    with_one_blocking_thread(async {
        let sink = capture_logs();
        let mem = segments_bucket();
        mem.put("f.yaml", &flag_file(1));
        mem.put(input.0, BROKEN);
        let refused = mem.files.lock().unwrap().get(input.0).cloned().unwrap();
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        rig.loader.pass().await;
        let before = sink.lines_with(TOLD);
        assert_eq!(before, 1, "{}", sink.text());
        mem.put(input.0, &input.1);
        drop_during_the_parse(&mut rig, &mem).await;
        mem.files
            .lock()
            .unwrap()
            .insert(input.0.to_owned(), refused);
        rig.loader.pass().await;
        rig.loader.pass().await;
        let told = (
            sink.lines_with(TOLD),
            sink.lines_with("is not failing any more"),
            sink.lines_with("is valid again"),
        );
        assert_eq!(told, (before, 0, 0), "{}", sink.text());
    });
}
