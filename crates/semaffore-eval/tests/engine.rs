//! Behaviour of the engine on small flags: reason, error code, cacheable.

use chrono::{DateTime, Utc};
use semaffore_config::Flags;
use semaffore_eval::{Clock, Context, Queries, evaluate};

struct Fixed;
impl Clock for Fixed {
    fn now(&self) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH
    }
}

const FLAGS: &str = r#"
static:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
ruled:
  variations: {on: true, off: false}
  targeting:
    - name: admins
      query: role eq "admin"
      variation: on
  defaultRule: {variation: off}
split:
  variations: {a: 1, b: 2}
  defaultRule: {percentage: {a: 50, b: 50}}
progressive:
  variations: {old: 1, new: 2}
  targeting:
    - name: ramp
      query: role eq "tester"
      progressiveRollout:
        initial: {variation: old, percentage: 0, date: 2025-01-01T00:00:00Z}
        end: {variation: new, percentage: 100, date: 2025-02-01T00:00:00Z}
  defaultRule: {variation: old}
ruled-split:
  variations: {a: 1, b: 2}
  targeting:
    - name: split-rule
      query: role eq "admin"
      percentage: {a: 50, b: 50}
  defaultRule: {variation: b}
no-default:
  variations: {a: 1}
scheduled:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2025-01-01T00:00:00Z
      defaultRule: {variation: b}
experiment:
  variations: {a: 1}
  experimentation: {start: 2030-01-01T00:00:00Z}
  defaultRule: {variation: a}
off:
  disable: true
  variations: {on: true}
  defaultRule: {variation: on}
"#;

#[test]
fn reasons() {
    let flags = Flags::from_yaml(FLAGS).unwrap().0;
    let with = |attrs: &str| Context {
        key: "u1".into(),
        attributes: serde_json::from_str(attrs).unwrap(),
        ..Context::default()
    };
    let admin = with(r#"{"role":"admin"}"#);
    let tester = with(r#"{"role":"tester"}"#);
    let plain = with("{}");
    let empty = Context::default();
    let dated = |text: &str| Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(
            r#"{{"semaphore":{{"currentDateTime":"{text}"}}}}"#
        ))
        .unwrap(),
        ..Context::default()
    };
    let before = dated("2024-12-01T00:00:00Z");
    let after = dated("2025-06-01T00:00:00Z");
    // (flag, context, variation, reason, error code, cacheable)
    let rows = [
        ("static", &plain, "on", "STATIC", None, true),
        ("ruled", &admin, "on", "TARGETING_MATCH", None, true),
        ("ruled", &plain, "off", "DEFAULT", None, true),
        ("off", &plain, "SdkDefault", "DISABLED", None, true),
        ("split", &plain, "b", "SPLIT", None, true),
        (
            "ruled-split",
            &admin,
            "b",
            "TARGETING_MATCH_SPLIT",
            None,
            true,
        ),
        (
            "progressive",
            &tester,
            "old",
            "TARGETING_MATCH_SPLIT",
            None,
            false,
        ),
        ("progressive", &plain, "old", "DEFAULT", None, true),
        ("scheduled", &before, "a", "STATIC", None, false),
        ("scheduled", &after, "b", "STATIC", None, false),
        ("experiment", &before, "SdkDefault", "DISABLED", None, false),
        (
            "no-default",
            &plain,
            "SdkDefault",
            "ERROR",
            Some("FLAG_CONFIG"),
            false,
        ),
        (
            "split",
            &empty,
            "SdkDefault",
            "ERROR",
            Some("TARGETING_KEY_MISSING"),
            false,
        ),
    ];
    for (name, ctx, want_variation, want_reason, want_code, want_cacheable) in rows {
        let flag = flags.get(name).unwrap();
        let got = evaluate(
            flag,
            name,
            ctx,
            &Fixed,
            &Queries::for_flags([flag]),
            &semaffore_rules::NoSegments,
        );
        let label = format!("{name} {ctx:?}");
        assert_eq!(got.variation, want_variation, "{label}");
        assert_eq!(got.reason.as_str(), want_reason, "{label}");
        assert_eq!(
            got.error_code.map(semaffore_eval::ErrorCode::as_str),
            want_code,
            "{label}"
        );
        assert_eq!(got.cacheable, want_cacheable, "{label}");
    }
}

#[test]
fn rule_name_and_metadata() {
    let flags = Flags::from_yaml(FLAGS).unwrap().0;
    let admin = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(r#"{"role":"admin"}"#).unwrap(),
        ..Context::default()
    };
    let got = evaluate(
        flags.get("ruled").unwrap(),
        "ruled",
        &admin,
        &Fixed,
        &Queries::for_flags(flags.values()),
        &semaffore_rules::NoSegments,
    );
    assert_eq!(got.rule_name.as_deref(), Some("admins"));
    assert_eq!(
        got.metadata
            .get("evaluatedRuleName")
            .and_then(|v| v.as_str()),
        Some("admins")
    );
    assert!(got.track_events);
}
