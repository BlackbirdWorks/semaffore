//! The schedule tick: the rows of semaphore `flagruntime/schedule_test.go`, and stamps recorded from Go's `stampOf`.

use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::ApiKey;
use semaffore_core::changes::{ChangeFeed, ChangeLane, Transport};
use semaffore_core::scheduled::{Schedule, stamp_of};
use semaffore_core::state::{FlagMap, FlagSetState, Registry, Snapshot};
use semaffore_eval::{PreparedFlag, Queries};

const FLAGS: &str = "
s:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
n:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: a}
e:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  experimentation:
    start: 2030-01-01T11:00:00Z
    end: 2030-01-01T13:00:00Z
p:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
";

const SET: &str = "a";

fn set() -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let flags: FlagMap = semaffore_testhelpers::flags(FLAGS)?
        .0
        .into_iter()
        .map(|(key, flag)| {
            let flag = Arc::new(PreparedFlag::new(flag, &Queries::default()));
            (key, flag)
        })
        .collect();
    Ok(FlagSetState::shared(
        SET.to_owned(),
        vec![ApiKey::from(SET.to_owned())],
        (Arc::new(flags), Arc::default()),
        "1".to_owned(),
        Arc::default(),
    ))
}

fn rig() -> Result<(Registry, Arc<ChangeFeed>, ChangeLane), Box<dyn std::error::Error>> {
    let (registry, feed) = (Registry::new(), Arc::new(ChangeFeed::new()));
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(Snapshot::new(vec![set()?]));
    let lane = feed.subscribe(Transport::Sse);
    Ok((registry, feed, lane))
}

fn at(text: &str) -> Result<Timestamp, jiff::Error> {
    format!("2030-01-01T{text}Z").parse()
}

#[tokio::test]
async fn each_border_passed_since_the_tick_before_is_one_change()
-> Result<(), Box<dyn std::error::Error>> {
    let (registry, _feed, mut lane) = rig()?;
    let mut schedule = Schedule::default();
    let steps: [(&str, &str, &[&str]); 10] = [
        ("the first tick only records its time", "10:00:00", &[]),
        (
            "one nanosecond before the window",
            "10:59:59.999999999",
            &[],
        ),
        ("at the start the window is open", "11:00:00", &["e"]),
        ("nothing due between the ticks", "11:45:00", &[]),
        ("the step takes effect", "12:00:00", &["s"]),
        ("a tick that moves back", "11:00:00", &[]),
        ("forward again, not news again", "12:30:00", &[]),
        ("at the end the flag is served", "13:00:00", &[]),
        ("after the end it is closed", "13:00:00.000000001", &["e"]),
        ("the same instant again", "13:00:00.000000001", &[]),
    ];
    for (name, now, want) in steps {
        let told = schedule.tick(&registry, at(now)?);
        assert_eq!(told, usize::from(!want.is_empty()), "{name}");
        assert_eq!(lane.waiting(), told, "{name}");
        if told == 1 {
            let change = lane.next().await.ok_or("closed")?;
            let updated: Vec<&str> = change
                .difference
                .updated
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                (change.flag_set.as_str(), updated),
                (SET, want.to_vec()),
                "{name}"
            );
            // time moves neither the number nor the tag of the configuration
            let current = registry.load();
            let set = current.resolve(SET).ok_or("no flag set")?;
            assert_eq!(change.identity, current.identity(&set), "{name}");
        }
    }
    Ok(())
}

#[test]
fn a_tick_with_nobody_listening_tells_nothing() -> Result<(), Box<dyn std::error::Error>> {
    let (registry, _feed, lane) = rig()?;
    drop(lane);
    let mut schedule = Schedule::default();
    schedule.tick(&registry, at("10:00:00")?);
    assert_eq!(schedule.tick(&registry, at("14:00:00")?), 0);
    Ok(())
}

#[test]
fn the_stamp_names_the_latest_date_that_passed() -> Result<(), Box<dyn std::error::Error>> {
    let set = set()?;
    let cases = [
        ("before every date", "10:00:00", None),
        ("at the start of the window", "11:00:00", Some("11:00:00")),
        ("between", "11:30:00", Some("11:00:00")),
        ("at the step", "12:00:00", Some("12:00:00")),
        ("after the end", "14:00:00", Some("13:00:00")),
    ];
    for (name, now, latest) in cases {
        let want = match latest {
            Some(date) => Some(stamp_of(at(date)?.as_nanosecond())),
            None => None,
        };
        assert_eq!(set.stamp(at(now)?), want, "{name}");
    }
    Ok(())
}

#[test]
fn the_stamp_has_the_text_of_go() {
    // seconds and nanoseconds since the epoch, and what Go's `stampOf` writes for them
    let cases: [(i128, i128, &str); 9] = [
        (0, 0, "0"),
        (-1, 0, "-gjdgxs"),
        (1_893_499_200, 0, "edw5g3wjf9c0"),
        (19_880_251_200, 0, "~94sllc0.0"),
        (-62_135_596_800, 0, "~-sjlxhc0.0"),
        (253_402_300_799, 500_000_000, "~38et6qnz.89oqgw"),
        (-11_663_395_200, 7, "~-5cvts00.7"),
        (9_223_372_036, 854_775_807, "1y2p0ij32e8e7"),
        (9_223_372_036, 854_775_808, "~48jcves.e4wt8g"),
    ];
    for (seconds, nanos, want) in cases {
        assert_eq!(
            stamp_of(seconds * 1_000_000_000 + nanos),
            want,
            "{seconds}.{nanos}"
        );
    }
}
