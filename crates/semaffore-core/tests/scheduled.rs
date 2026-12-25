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
            (key, flag.into())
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
        // the window closes right after its end, with the same stamp, as in semaphore
        ("at the end", "13:00:00", Some("13:00:00")),
        (
            "right after the end",
            "13:00:00.000000001",
            Some("13:00:00"),
        ),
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
        (19_880_942_400, 0, "~94sllc0.0"),
        (-62_135_596_800, 0, "~-sjlxhc0.0"),
        (253_402_300_799, 500_000_000, "~38et6qnz.89oqgw"),
        (-11_662_963_200, 7, "~-5cvts00.7"),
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

fn stepping(name: &str, key: Option<&str>) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let mut state = set()?;
    name.clone_into(&mut state.name);
    state.api_keys = key
        .map(|key| ApiKey::from(key.to_owned()))
        .into_iter()
        .collect();
    Ok(state)
}

/// semaphore `schedule_herd_test.go` and `schedule_public_test.go`.
#[tokio::test]
async fn every_flag_set_with_a_due_date_gets_one_change() -> Result<(), Box<dyn std::error::Error>>
{
    let cases = [
        (
            "two keyed flag sets",
            [Some("x"), Some("y")],
            vec!["x", "y"],
        ),
        (
            "a keyless one and the public set",
            [Some("x"), None],
            vec!["x", "y", "@public"],
        ),
    ];
    for (name, keys, want) in cases {
        let (registry, _feed, mut lane) = rig()?;
        registry.store(Snapshot::new(vec![
            stepping("x", keys[0])?,
            stepping("y", keys[1])?,
        ]));
        // what the publication itself told
        while lane.waiting() > 0 {
            lane.next().await;
        }
        let mut schedule = Schedule::default();
        schedule.tick(&registry, at("11:59:00")?);
        assert_eq!(
            schedule.tick(&registry, at("12:00:00")?),
            want.len(),
            "{name}"
        );
        let mut told = Vec::new();
        while lane.waiting() > 0 {
            told.push(lane.next().await.ok_or("closed")?.flag_set);
        }
        assert_eq!(told, want, "{name}");
        assert_eq!(schedule.tick(&registry, at("12:00:01")?), 0, "{name}");
    }
    Ok(())
}

/// semaphore `TestEngine_ScheduleTick_SwapAndStepInTheSameWindow`: a swap and a step that fall before the reader takes
/// them are one change.
#[tokio::test]
async fn a_swap_and_a_step_in_one_window_are_one_change() -> Result<(), Box<dyn std::error::Error>>
{
    let (registry, _feed, mut lane) = rig()?;
    let mut schedule = Schedule::default();
    schedule.tick(&registry, at("11:59:00")?);
    let mut next = set()?;
    let mut flags = FlagMap::clone(&next.flags);
    flags.remove("p");
    next.flags = Arc::new(flags);
    registry.store(Snapshot::after(&registry.load(), vec![next]));
    assert_eq!(schedule.tick(&registry, at("12:30:00")?), 1);
    assert_eq!(lane.waiting(), 1);
    let change = lane.next().await.ok_or("closed")?;
    assert_eq!(change.difference.deleted.keys().collect::<Vec<_>>(), ["p"]);
    assert_eq!(change.difference.updated.keys().collect::<Vec<_>>(), ["s"]);
    Ok(())
}

/// Two ticks that nobody read between are one update from the first to the second, as semaphore composes them: the two
/// sides are of different dates. One tick over both dates would find the flag outside its window twice and say nothing.
#[tokio::test]
async fn ticks_that_waited_are_one_update_although_the_flag_is_as_before()
-> Result<(), Box<dyn std::error::Error>> {
    let (registry, feed, _sse) = rig()?;
    let mut lane = feed.subscribe(Transport::WebSocket);
    for (name, ticks, told) in [
        ("one tick", &["10:00:00", "14:00:00"][..], false),
        ("two", &["10:00:00", "11:00:00", "14:00:00"], true),
    ] {
        let mut schedule = Schedule::default();
        for now in ticks {
            schedule.tick(&registry, at(now)?);
        }
        let change = lane.next().await.ok_or("closed")?;
        assert_eq!(change.difference.updated.contains_key("e"), told, "{name}");
    }
    Ok(())
}

/// A flag set of the flags of `text`.
fn flag_set(
    text: &str,
    name: &str,
    key: Option<&str>,
) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let flags = semaffore_testhelpers::flags(text)?.0;
    let queries = Queries::for_flags(flags.values());
    let terms: std::collections::BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .filter(|(_, terms)| !terms.is_empty())
        .collect();
    let flags: FlagMap = flags
        .into_iter()
        .map(|(key, flag)| (key, Arc::new(PreparedFlag::new(flag, &queries)).into()))
        .collect();
    Ok(FlagSetState::shared(
        name.to_owned(),
        key.map(|key| ApiKey::from(key.to_owned()))
            .into_iter()
            .collect(),
        (Arc::new(flags), Arc::new(queries)),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, None))
}

/// The flag set `name` of the flags of `text`, with its name as its key.
fn keyed(text: &str, name: &str) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    flag_set(text, name, Some(name))
}

/// The flag sets of `FLAGS`-like texts, one for each name with its key, all with the same flags.
fn serve(
    text: &str,
    sets: &[(&str, Option<&str>)],
) -> Result<(Registry, Arc<ChangeFeed>, ChangeLane), Box<dyn std::error::Error>> {
    let sets = sets
        .iter()
        .map(|(name, key)| flag_set(text, name, *key))
        .collect::<Result<Vec<_>, _>>()?;
    let (registry, feed) = (Registry::new(), Arc::new(ChangeFeed::new()));
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(Snapshot::new(sets));
    let lane = feed.subscribe(Transport::WebSocket);
    Ok((registry, feed, lane))
}

/// The changes that wait, by flag set, each with the flags it names.
async fn waiting(lane: &mut ChangeLane) -> Result<Vec<(String, String)>, &'static str> {
    let mut told = Vec::new();
    while lane.waiting() > 0 {
        let change = lane.next().await.ok_or("closed")?;
        let flags: Vec<&str> = change
            .difference
            .updated
            .keys()
            .map(String::as_str)
            .collect();
        told.push((change.flag_set.clone(), flags.join(",")));
    }
    told.sort();
    Ok(told)
}

/// semaphore `schedule_herd_test.go` and `schedule_public_test.go`: one change for each flag set that stepped, the
/// public one included, with every flag that stepped, and none a second time.
#[tokio::test]
async fn flag_sets_that_step_at_once_are_told_once_each() -> Result<(), Box<dyn std::error::Error>>
{
    let flags = ["step-0", "step-1", "step-2"].map(|name| {
        format!("{name}:\n  variations: {{a: 1, b: 2}}\n  defaultRule: {{variation: a}}\n  scheduledRollout:\n    - date: 2030-01-01T12:00:00Z\n      defaultRule: {{variation: b}}\n")
    });
    let flags = flags.concat();
    let all = "step-0,step-1,step-2";
    let named = |names: &[&str]| -> Vec<(String, String)> {
        let told = names.iter();
        told.map(|name| ((*name).to_owned(), all.to_owned()))
            .collect()
    };
    for (row, sets, want) in [
        (
            "many keyed",
            vec![("a", Some("a")), ("b", Some("b")), ("c", Some("c"))],
            named(&["a", "b", "c"]),
        ),
        (
            "a public one is told by its name and as public",
            vec![("pub", None)],
            named(&["pub", semaffore_core::state::PUBLIC_NAME]),
        ),
    ] {
        let (registry, _feed, mut lane) = serve(&flags, &sets)?;
        let mut schedule = Schedule::default();
        for (name, now, told) in [
            ("the first tick", "11:59:00", &[][..]),
            ("the date", "12:00:00", &want[..]),
            ("the next second", "12:00:01", &[]),
            ("much later", "13:30:00", &[]),
        ] {
            assert_eq!(
                schedule.tick(&registry, at(now)?),
                told.len(),
                "{row}: {name}"
            );
            let mut told = told.to_vec();
            told.sort();
            assert_eq!(waiting(&mut lane).await?, told, "{row}: {name}");
        }
    }
    Ok(())
}

/// semaphore `schedule_refused_test.go`: a step of a flag that uses segments is told with both sides as the
/// configuration route serves them, the stored flag refused: nothing of the step.
#[tokio::test]
async fn a_step_of_a_segment_flag_is_shown_as_stored() -> Result<(), Box<dyn std::error::Error>> {
    const SEGMENT: &str = "seg:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {name: members, query: 'targetingKey in segment(\"crowd\")', variation: a}\n  defaultRule: {variation: a}\n  version: stored\n  metadata: {origin: stored}\n  trackEvents: true\n  scheduledRollout:\n    - date: 2030-01-01T12:00:00Z\n      defaultRule: {variation: b}\n      version: stepped\n      metadata: {origin: stepped}\n      trackEvents: false\n";
    let (registry, _feed, mut lane) = serve(SEGMENT, &[("a", Some("a"))])?;
    let mut schedule = Schedule::default();
    assert_eq!(schedule.tick(&registry, at("10:00:00")?), 0);
    assert_eq!(schedule.tick(&registry, at("12:00:00")?), 1);
    let change = lane.next().await.ok_or("closed")?;
    let update = change.difference.updated.get("seg").ok_or("no update")?;
    let shown = semaffore_core::inprocess::InProcess::default();
    for (side, told) in [("before", &update.before), ("after", &update.after)] {
        let text = String::from_utf8(told.definition("seg", &shown)?)?;
        for wanted in [
            r#""version":"stored""#,
            r#""trackEvents":true"#,
            r#""origin":"stored""#,
            r#""semaphore_in_process_refused":"#,
        ] {
            assert!(text.contains(wanted), "{side}: {wanted} in {text}");
        }
        for unwanted in ["stepped", "scheduledRollout", "targeting"] {
            assert!(!text.contains(&format!("\"{unwanted}\"")), "{side}: {text}");
        }
    }
    Ok(())
}

fn utc(text: &str) -> Result<Timestamp, jiff::Error> {
    text.parse()
}

/// The one change that waits, with no other behind it.
async fn the_change(
    lane: &mut ChangeLane,
) -> Result<semaffore_core::changes::Change, &'static str> {
    assert_eq!(lane.waiting(), 1, "one change, not several");
    lane.next().await.ok_or("closed")
}

/// semaphore `TestEngine_ScheduleTick_TwoTicksKeepTheLaterStamp`: two ticks and a swap that nobody read are one
/// change, and its stamp is the one of the later tick, also after the range of 64-bit nanoseconds.
#[tokio::test]
async fn two_ticks_keep_the_later_stamp() -> Result<(), Box<dyn std::error::Error>> {
    for year in [2030, 2600] {
        let flags = format!(
            "s:\n  variations: {{a: 1, b: 2, c: 3}}\n  defaultRule: {{variation: a}}\n  scheduledRollout:\n    - date: {year}-01-01T12:00:00Z\n      defaultRule: {{variation: b}}\n    - date: {year}-01-02T12:00:00Z\n      defaultRule: {{variation: c}}\n"
        );
        let extra =
            format!("{flags}extra:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n");
        let (registry, _feed, mut lane) = serve(&flags, &[("a", Some("a"))])?;
        let mut schedule = Schedule::default();
        let day = |time: &str| utc(&format!("{year}-01-{time}Z"));
        assert_eq!(schedule.tick(&registry, day("01T11:00:00")?), 0);
        assert_eq!(schedule.tick(&registry, day("01T12:30:00")?), 1, "{year}");
        registry.store(Snapshot::after(&registry.load(), vec![keyed(&extra, "a")?]));
        assert_eq!(schedule.tick(&registry, day("02T12:30:00")?), 1, "{year}");
        let change = the_change(&mut lane).await?;
        let served = change.served.ok_or("served")?;
        let stamp = served.stamp(day("02T12:30:00")?);
        assert_eq!(
            stamp,
            Some(stamp_of(day("02T12:00:00")?.as_nanosecond())),
            "{year}"
        );
        assert_ne!(stamp, served.stamp(day("01T12:30:00")?), "{year}");
    }
    Ok(())
}

/// semaphore `TestEngine_ScheduleTick_FirstTick`, "first tick after elapsed dates".
#[tokio::test]
async fn a_first_tick_after_elapsed_dates_tells_nothing() -> Result<(), Box<dyn std::error::Error>>
{
    let (registry, _feed, mut lane) = rig()?;
    let mut schedule = Schedule::default();
    assert_eq!(schedule.tick(&registry, at("12:30:00")?), 0);
    assert_eq!(lane.waiting(), 0);
    assert_eq!(schedule.tick(&registry, at("13:00:00.000000001")?), 1);
    let change = the_change(&mut lane).await?;
    assert_eq!(change.difference.updated.keys().collect::<Vec<_>>(), ["e"]);
    Ok(())
}

/// semaphore `TestEngine_ScheduleTick_SwapAndStepInTheSameWindow`: the stepped flag's own definition changes in the
/// window. One change, from what was served before the window, with the stamp of the latest date.
#[tokio::test]
async fn a_new_definition_of_the_stepped_flag_is_one_change_with_the_step()
-> Result<(), Box<dyn std::error::Error>> {
    for year in [2030, 2600] {
        let flags = |variation: &str| {
            format!(
                "s:\n  variations: {{a: 1, b: 2, c: 3}}\n  defaultRule: {{variation: {variation}}}\n  scheduledRollout:\n    - date: {year}-01-01T12:00:00Z\n      defaultRule: {{variation: b}}\n"
            )
        };
        let (registry, _feed, mut lane) = serve(&flags("a"), &[("a", Some("a"))])?;
        let mut schedule = Schedule::default();
        let day = |time: &str| utc(&format!("{year}-01-01T{time}Z"));
        assert_eq!(schedule.tick(&registry, day("11:59:00")?), 0);
        assert_eq!(schedule.tick(&registry, day("12:30:00")?), 1, "{year}");
        let next = keyed(&flags("c"), "a")?;
        registry.store(Snapshot::after(&registry.load(), vec![next]));
        let change = the_change(&mut lane).await?;
        let updated = &change.difference.updated;
        assert_eq!(updated.keys().collect::<Vec<_>>(), ["s"], "{year}");
        let before = updated.get("s").ok_or("no update")?;
        let shown = semaffore_core::inprocess::InProcess::default();
        let before = String::from_utf8(before.before.definition("s", &shown)?)?;
        assert!(
            before.contains(r#""defaultRule":{"variation":"a"}"#),
            "{year}: {before}"
        );
        let served = change.served.ok_or("served")?;
        assert_eq!(
            served.stamp(day("12:30:00")?),
            Some(stamp_of(day("12:00:00")?.as_nanosecond())),
            "{year}"
        );
    }
    Ok(())
}
