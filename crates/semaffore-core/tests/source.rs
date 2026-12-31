//! The source port: its values, and the methods that it gives to an implementation that has only `list` and `read`.
//! `list` and `read` are the implementor's.

use std::sync::{Arc, Mutex, PoisonError};

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Elapsed, FolderPage, Limit, Limited, Monotonic, Object, ObjectInfo, Source,
    SourceError, Version,
};

/// A source that lists the keys it holds and reads nothing.
struct Keys {
    held: &'static [&'static str],
    failing: bool,
}

impl Source for Keys {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let found = self
            .held
            .iter()
            .filter(|key| key.starts_with(prefix))
            .map(|key| info(key))
            .collect();
        let answer = if self.failing {
            Err(SourceError::NotFound)
        } else {
            Ok(found)
        };
        Box::pin(async { answer })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::NotFound) })
    }
}

const fn held(failing: bool) -> Keys {
    Keys {
        held: &["a.yaml", "a.yaml.old", "b.yaml"],
        failing,
    }
}

fn info(key: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new("v"),
        size: None,
        modified: None,
    }
}

fn keys(found: Result<Vec<ObjectInfo>, SourceError>) -> Result<Vec<String>, SourceError> {
    found.map(|found| found.into_iter().map(|object| object.key).collect())
}

#[rstest]
#[case::text("etag")]
#[case::empty("")]
fn new(#[case] text: &str) {
    assert_eq!(Version::new(text), Version::new(text.to_owned()));
}

#[rstest]
#[case::text("etag")]
#[case::empty("")]
fn as_str(#[case] text: &str) {
    assert_eq!(Version::new(text).as_str(), text);
}

#[rstest]
#[case::denied(SourceError::Denied, true)]
#[case::a_listing_denied(SourceError::ListingDenied { answer: "no".to_owned() }, true)]
#[case::missing(SourceError::NotFound, false)]
#[case::failed(SourceError::failed("denied"), false)]
fn is_denied(#[case] error: SourceError, #[case] want: bool) {
    assert_eq!(error.is_denied(), want);
}

#[rstest]
#[case::words("timeout", "source failed: timeout")]
#[case::none("", "source failed: ")]
fn failed(#[case] detail: &str, #[case] want: &str) {
    assert_eq!(SourceError::failed(detail).to_string(), want);
}

#[rstest]
#[case::no_wait_is_asked(held(false))]
#[case::nor_after_a_failing_listing(held(true))]
fn asked_wait(#[case] source: Keys) {
    assert_eq!(source.asked_wait(), None);
}

#[rstest]
#[case::exactly_the_key("a.yaml", false, Ok(vec!["a.yaml".to_owned()]))]
#[case::a_prefix_is_no_object("a", false, Ok(vec![]))]
#[case::a_listing_that_fails("a.yaml", true, Err(SourceError::NotFound))]
#[tokio::test]
async fn head(
    #[case] key: &str,
    #[case] failing: bool,
    #[case] want: Result<Vec<String>, SourceError>,
) {
    let (found, paged) = held(failing).head(key).await;
    assert_eq!((keys(found), paged), (want, false));
}

#[rstest]
#[case::as_head("a.yaml", false, Ok(vec!["a.yaml".to_owned()]))]
#[case::a_listing_that_fails_as_head("a.yaml", true, Err(SourceError::NotFound))]
#[tokio::test]
async fn head_in_reached(
    #[case] key: &str,
    #[case] failing: bool,
    #[case] want: Result<Vec<String>, SourceError>,
) {
    let (found, paged) = held(failing).head_in_reached(key).await;
    assert_eq!((keys(found), paged), (want, false));
}

#[rstest]
#[case::the_listing("b", false, Ok(vec!["b.yaml".to_owned()]))]
#[case::a_listing_that_fails("b", true, Err(SourceError::NotFound))]
#[tokio::test]
async fn list_paged(
    #[case] prefix: &str,
    #[case] failing: bool,
    #[case] want: Result<Vec<String>, SourceError>,
) {
    let (found, paged) = held(failing).list_paged(prefix).await;
    assert_eq!((keys(found), paged), (want, false));
}

#[rstest]
#[case::under_the_bound(9)]
#[case::over_the_bound_is_still_whole(1)]
#[tokio::test]
async fn list_bounded(#[case] max_keys: usize) {
    let (found, paged) = held(false).list_bounded("a", max_keys).await;
    let want = Ok(vec!["a.yaml".to_owned(), "a.yaml.old".to_owned()]);
    assert_eq!((keys(found), paged), (want, false));
}

/// A source that notes the places it is told to forget.
#[derive(Default)]
struct Forgetful(Arc<Mutex<Vec<String>>>);

impl Source for Forgetful {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::NotFound) })
    }

    fn forget_listing(&self, place: &str) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(place.to_owned());
    }
}

/// The request limit passes the word on to the source it wraps, and takes no request for it.
#[rstest]
#[case::a_prefix_reaches_the_wrapped_source("sets/")]
#[case::a_key_reaches_the_wrapped_source("a.yaml")]
fn forget_listing(#[case] place: &str) {
    let inner = Forgetful::default();
    let forgotten = Arc::clone(&inner.0);
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let limit = Arc::new(Limit::new(1, clock));
    let source = Limited::behind(inner, Arc::clone(&limit));
    source.forget_listing(place);
    assert_eq!(
        *forgotten.lock().unwrap_or_else(PoisonError::into_inner),
        [place]
    );
    assert!(limit.take().is_ok(), "no request was taken");
}

/// A source that keeps nothing of a listing has nothing to drop: the default leaves its answers as they were.
#[rstest]
#[case::a_key_it_holds("a.yaml")]
#[case::a_key_under_a_prefix("b.yaml")]
#[tokio::test]
async fn forget_listing_by_default(#[case] place: &str) {
    let source = held(false);
    source.forget_listing(place);
    let (found, _) = source.head(place).await;
    assert_eq!(keys(found), Ok(vec![place.to_owned()]));
}

#[rstest]
#[case::not_by_default(held(false))]
#[case::nor_when_its_listing_fails(held(true))]
fn lists_folders(#[case] source: Keys) {
    assert!(!source.lists_folders());
}

#[rstest]
#[case::the_first_page("", None)]
#[case::a_next_page("sets/", Some("t"))]
#[tokio::test]
async fn list_folder(#[case] folder: &str, #[case] token: Option<&str>) {
    let page: Result<FolderPage, SourceError> = held(false).list_folder(folder, token).await;
    assert_eq!(page, Err(SourceError::failed("unsupported")));
}

#[rstest]
#[case::none_by_default(held(false))]
#[case::nor_for_a_failing_source(held(true))]
fn request_limit(#[case] source: Keys) {
    assert_eq!(source.request_limit(), None);
}
