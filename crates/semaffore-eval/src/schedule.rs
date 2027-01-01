//! Scheduled rollout steps (port of `applyScheduledRolloutSteps`, `MergeSetOfRules` and `Rule.MergeRules`).

use std::collections::BTreeMap;

use semaffore_config::{
    Experimentation, Flag, Percentages, ProgressiveRollout, ProgressiveRolloutStep, Rule,
    ScheduledStep,
};

/// A step is due when its date is not after the evaluation date.
fn is_due(step: &ScheduledStep, now: i128) -> bool {
    step.date.is_some_and(|d| d.unix_nanos() <= now)
}

fn merge_step(target: &mut Option<ProgressiveRolloutStep>, update: &ProgressiveRolloutStep) {
    let current = target.get_or_insert(ProgressiveRolloutStep {
        variation: None,
        percentage: None,
        date: None,
    });
    if update.variation.is_some() {
        current.variation.clone_from(&update.variation);
    }
    if update.date.is_some() {
        current.date = update.date;
    }
    if update.percentage.is_some() {
        current.percentage = update.percentage;
    }
}

/// `Rule.MergeRules`: the fields the update sets replace the ones of the rule.
fn merge_rule(rule: &mut Rule, update: &Rule) {
    if update.disable.is_some() {
        rule.disable = update.disable;
    }
    if update.query.is_some() {
        rule.query.clone_from(&update.query);
    }
    if update.variation.is_some() {
        rule.variation.clone_from(&update.variation);
    }
    if update.on_error.is_some() {
        rule.on_error = update.on_error;
    }
    if let Some(rollout) = &update.progressive_rollout {
        merge_rollout(&mut rule.progressive_rollout, rollout);
    }
    if let Some(updated) = &update.percentage {
        let held = rule.percentage.take().unwrap_or_default();
        rule.percentage = Some(merge_shares(&held, updated));
    }
}

/// Merge the steps an update brings into the rollout of the rule, which is made when there is none.
fn merge_rollout(current: &mut Option<Box<ProgressiveRollout>>, update: &ProgressiveRollout) {
    let mut merged = current.take().unwrap_or_else(|| {
        Box::new(ProgressiveRollout {
            initial: Some(empty_step()),
            end: Some(empty_step()),
        })
    });
    if let Some(initial) = &update.initial {
        merge_step(&mut merged.initial, initial);
    }
    if let Some(end) = &update.end {
        merge_step(&mut merged.end, end);
    }
    *current = Some(merged);
}

/// A share below zero removes its variation.
fn merge_shares(held: &Percentages, updated: &Percentages) -> Percentages {
    let mut merged: BTreeMap<String, f64> = held
        .iter()
        .map(|(name, share)| (name.to_owned(), share))
        .collect();
    for (name, share) in updated.iter() {
        if share < 0.0 {
            merged.remove(name);
        } else {
            merged.insert(name.to_owned(), share);
        }
    }
    merged.into()
}

const fn empty_step() -> ProgressiveRolloutStep {
    ProgressiveRolloutStep {
        variation: None,
        percentage: None,
        date: None,
    }
}

/// `MergeSetOfRules`: named updates edit the rules of that name, the others are appended.
fn merge_rules(rules: &mut Vec<Rule>, updates: &[Rule]) {
    let mut edited: Vec<Box<str>> = Vec::new();
    for rule in rules.iter_mut() {
        let Some(name) = rule.name.clone().filter(|n| !n.is_empty()) else {
            continue;
        };
        // the last update of that name wins, as the map of Go keeps the last one
        if let Some(update) = updates
            .iter()
            .rev()
            .find(|u| u.name.as_deref() == Some(name.as_ref()))
        {
            merge_rule(rule, update);
            edited.push(name);
        }
    }
    for update in updates {
        let merged = update
            .name
            .as_deref()
            .is_some_and(|n| edited.iter().any(|e| e.as_ref() == n));
        if !merged {
            rules.push(update.clone());
        }
    }
}

/// Merge one step into the flag.
pub fn apply_step(flag: &mut Flag, step: &ScheduledStep) {
    let mut rules = flag.targeting.take().unwrap_or_default().into_vec();
    merge_rules(&mut rules, step.targeting.as_deref().unwrap_or(&[]));
    flag.targeting = Some(rules.into_boxed_slice());
    if step.disable.is_some() {
        flag.disable = step.disable;
    }
    if step.track_events.is_some() {
        flag.track_events = step.track_events;
    }
    if let Some(update) = &step.default_rule {
        match flag.default_rule.as_mut() {
            Some(rule) => merge_rule(rule, update),
            None => flag.default_rule = Some(update.clone()),
        }
    }
    if let Some(variations) = &step.variations {
        flag.overlay_variations(variations);
    }
    if step.version.is_some() {
        flag.version.clone_from(&step.version);
    }
    if let Some(update) = &step.experimentation {
        let mut current = flag.experimentation.take().unwrap_or_else(|| {
            Box::new(Experimentation {
                start: None,
                end: None,
            })
        });
        if update.start.is_some() {
            current.start = update.start;
        }
        if update.end.is_some() {
            current.end = update.end;
        }
        flag.experimentation = Some(current);
    }
}

/// The flag with the steps that are due at `now` applied, oldest first (stable for equal dates); `None` when no step is
/// due and the flag serves as it is.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::schedule::with_due_steps;
///
/// let yaml = r#"
/// flag-a:
///   variations: {off: false, on: true}
///   defaultRule: {variation: off}
///   scheduledRollout:
///     - date: 2026-01-01T00:00:00Z
///       defaultRule: {variation: on}
/// "#;
/// let flags = Flags::from_yaml_noting(yaml)?.0;
/// let flag = flags.0.get("flag-a").ok_or("missing flag")?;
/// assert!(with_due_steps(flag, 0).is_none());
/// assert!(with_due_steps(flag, i128::MAX).is_some());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn with_due_steps(flag: &Flag, now: i128) -> Option<Flag> {
    let steps = flag.scheduled_rollout.as_deref()?;
    let mut due: Vec<&ScheduledStep> = steps.iter().filter(|s| is_due(s, now)).collect();
    if due.is_empty() {
        return None;
    }
    due.sort_by_key(|s| s.date.map(semaffore_config::UtcTime::unix_nanos));
    let mut copy = flag.clone();
    for step in due {
        apply_step(&mut copy, step);
    }
    Some(copy)
}

/// Whether how the flag serves changes with the date in steps.
///
/// That is: it has scheduled steps or an experimentation window (semaphore `DependsOnDate`). A progressive rollout
/// moves with the date too, but with no step to announce.
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::schedule::{boundaries, changed_between, depends_on_date};
///
/// let yaml = "f: {variations: {a: 1}, defaultRule: {variation: a}, experimentation: {end: 1970-01-01T00:00:01Z}}";
/// let flags = Flags::from_yaml_noting(yaml)?.0;
/// let flag = flags.0.get("f").ok_or("missing flag")?;
/// assert!(depends_on_date(flag));
/// assert_eq!(boundaries(flag).collect::<Vec<_>>(), [1_000_000_000]);
/// // the window is open at its last instant and closed after it
/// assert!(!changed_between(flag, 0, 1_000_000_000));
/// assert!(changed_between(flag, 1_000_000_000, 1_000_000_001));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub const fn depends_on_date(flag: &Flag) -> bool {
    flag.scheduled_rollout.is_some() || flag.experimentation.is_some()
}

/// Each date at which the flag may be served differently, in nanoseconds since the epoch.
///
/// These are the date of each scheduled step, and the ends of the experimentation window of the flag and of its steps
/// (semaphore `Boundaries`).
pub fn boundaries(flag: &Flag) -> impl Iterator<Item = i128> {
    let steps = flag.scheduled_rollout.iter().flatten();
    let windows = flag.experimentation.as_deref().copied().into_iter().chain(
        steps
            .clone()
            .filter_map(|step| step.experimentation.as_deref().copied()),
    );
    windows
        .flat_map(|window| [window.start, window.end])
        .chain(steps.map(|step| step.date))
        .filter_map(|date| Some(date?.unix_nanos()))
}

fn experiment_over(flag: &Flag, at: i128) -> bool {
    flag.experimentation.as_deref().is_some_and(|window| {
        window.start.is_some_and(|start| at < start.unix_nanos())
            || window.end.is_some_and(|end| at > end.unix_nanos())
    })
}

/// The flag as it is served at `at`, with an empty list of rules as none, which a merge of a step leaves.
fn served_at(flag: &Flag, at: i128) -> Flag {
    let mut served = with_due_steps(flag, at).unwrap_or_else(|| flag.clone());
    if served.targeting.as_ref().is_some_and(|r| r.is_empty()) {
        served.targeting = None;
    }
    served
}

/// Whether the flag is served differently at the two dates.
///
/// A step that is due at the later one and not at the earlier one changes what the flag does, or the experimentation
/// window opens or closes in between (semaphore `ChangedBetween`).
#[must_use]
pub fn changed_between(flag: &Flag, earlier: i128, later: i128) -> bool {
    let (before, after) = (served_at(flag, earlier), served_at(flag, later));
    experiment_over(&before, earlier) != experiment_over(&after, later)
        || !before.same_definition(&after)
}
