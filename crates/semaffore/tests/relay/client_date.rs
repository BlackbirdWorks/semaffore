//! `server.allowContextDateTime` (semaphore `corehttp/schedule_test.go`,
//! `TestSchedule_ClientDateIsIgnoredWhenTheSettingIsOff`): with the setting off, a client cannot open a scheduled
//! rollout early or bring back an ended experimentation.

use rstest::rstest;
use semaffore_testhelpers::word_of;

use super::{Rig, TENANT};

/// The flags of semaphore's `scheduleFlags` that its table reads. The clock of the rig is 2025-06-15T12:00:00Z.
const FLAGS: &str = "
step-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-15T13:00:00Z
      defaultRule: {name: default, variation: new}
window-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2025-06-15T13:00:00Z
    end: 2025-06-15T14:00:00Z
ramp-flag:
  variations: {old: old, new: new}
  defaultRule:
    name: ramp
    progressiveRollout:
      initial: {variation: old, percentage: 0, date: 2025-06-15T13:00:00Z}
      end: {variation: new, percentage: 100, date: 2025-06-15T14:00:00Z}
ended-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    end: 2025-06-15T11:00:00Z
static-flag:
  variations: {a: a, b: b}
  defaultRule: {name: default, variation: a}
";

const DISABLED: &str = "(DISABLED)";

/// The value the client sees, or `(DISABLED)` when it would take its own default.
fn outcome(flag: &serde_json::Value) -> String {
    if flag["reason"] == "DISABLED" {
        return DISABLED.to_owned();
    }
    flag["value"].as_str().unwrap_or_default().to_owned()
}

async fn post(rig: &Rig, path: &str, body: &str) -> serde_json::Value {
    let response = rig
        .client
        .post(rig.url(path))
        .header("X-API-Key", word_of(TENANT))
        .header("Content-Type", "application/json")
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{path} {body}");
    serde_json::from_str(&response.text().await.unwrap()).unwrap()
}

/// `at_clock`: the outcome at the clock of the relay; `at_client`: at each date of semaphore's table (inside the window
/// that ended, at the end of the one still to open, and 1000 hours after the clock of the relay). The rows with the
/// setting on show that the dates of these requests do move the clock.
#[rstest]
#[case::a_scheduled_step("step-flag", ("old", ["old", "new", "new"]))]
#[case::a_progressive_rollout("ramp-flag", ("old", ["old", "new", "new"]))]
#[case::a_window_still_to_open("window-flag", (DISABLED, [DISABLED, "on", DISABLED]))]
#[case::a_window_that_ended("ended-flag", (DISABLED, ["on", DISABLED, DISABLED]))]
#[case::a_static_flag("static-flag", ("a", ["a", "a", "a"]))]
#[tokio::test]
async fn the_date_of_the_client_is_ignored_when_the_setting_is_off(
    #[case] flag: &str,
    #[case] outcomes: (&str, [&str; 3]),
    #[values(false, true)] allowed: bool,
    #[values("semaphore", "gofeatureflag")] name: &str,
    #[values(
        (0, "2025-06-15T10:00:00Z"),
        (1, "2025-06-15T14:00:00Z"),
        (2, "2025-07-27T04:00:00Z")
    )]
    date: (usize, &str),
) {
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", FLAGS.to_owned()),
    ];
    let extra = format!("  allowContextDateTime: {allowed}\n");
    let rig = Box::pin(Rig::start(&files, &extra)).await;
    let (index, date) = date;
    let (at_clock, at_client) = outcomes;
    let body =
        format!(r#"{{"context":{{"targetingKey":"u","{name}":{{"currentDateTime":"{date}"}}}}}}"#);
    let want = if allowed { at_client[index] } else { at_clock };
    let path = format!("/ofrep/v1/evaluate/flags/{flag}");
    let single = post(&rig, &path, &body).await;
    assert_eq!(outcome(&single), want, "single");
    let bulk = post(&rig, "/ofrep/v1/evaluate/flags", &body).await;
    let item = bulk["flags"]
        .as_array()
        .and_then(|flags| flags.iter().find(|item| item["key"] == flag))
        .unwrap();
    assert_eq!(outcome(item), want, "bulk");
    rig.stop().await;
}
