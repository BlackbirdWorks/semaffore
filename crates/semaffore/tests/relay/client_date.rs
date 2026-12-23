//! `server.allowContextDateTime` (semaphore `corehttp/schedule_test.go`,
//! `TestSchedule_ClientDateIsIgnoredWhenTheSettingIsOff`): with the setting off, a client cannot open a scheduled
//! rollout early or bring back an ended experimentation.

use super::{Rig, TENANT, decode};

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
        .header("X-API-Key", decode(TENANT))
        .header("Content-Type", "application/json")
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{path} {body}");
    serde_json::from_str(&response.text().await.unwrap()).unwrap()
}

#[tokio::test]
async fn the_date_of_the_client_is_ignored_when_the_setting_is_off() {
    // the dates of semaphore's table: inside the window that ended, at the end of the one still to open, and 1000 hours
    // after the clock of the relay
    const DATES: [&str; 3] = [
        "2025-06-15T10:00:00Z",
        "2025-06-15T14:00:00Z",
        "2025-07-27T04:00:00Z",
    ];
    // flag, outcome at the clock of the relay, outcome at each of the `DATES`
    let table = [
        ("step-flag", "old", ["old", "new", "new"]),
        ("ramp-flag", "old", ["old", "new", "new"]),
        ("window-flag", DISABLED, [DISABLED, "on", DISABLED]),
        ("ended-flag", DISABLED, ["on", DISABLED, DISABLED]),
        ("static-flag", "a", ["a", "a", "a"]),
    ];
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", FLAGS.to_owned()),
    ];
    // the control rig (setting on) shows that the dates of these requests do move the clock
    for (setting, allowed) in [("false", false), ("true", true)] {
        let extra = format!("  allowContextDateTime: {setting}\n");
        let rig = Box::pin(Rig::start(&files, &extra)).await;
        for name in ["semaphore", "gofeatureflag"] {
            for (index, date) in DATES.iter().enumerate() {
                let body = format!(
                    r#"{{"context":{{"targetingKey":"u","{name}":{{"currentDateTime":"{date}"}}}}}}"#
                );
                let bulk = post(&rig, "/ofrep/v1/evaluate/flags", &body).await;
                for (flag, at_clock, at_client) in table {
                    let want = if allowed { at_client[index] } else { at_clock };
                    let case = format!("{setting} {name} {date} {flag}");
                    let path = format!("/ofrep/v1/evaluate/flags/{flag}");
                    let single = post(&rig, &path, &body).await;
                    assert_eq!(outcome(&single), want, "single {case}");
                    let item = bulk["flags"]
                        .as_array()
                        .and_then(|flags| flags.iter().find(|item| item["key"] == flag))
                        .unwrap();
                    assert_eq!(outcome(item), want, "bulk {case}");
                }
            }
        }
        rig.stop().await;
    }
}
