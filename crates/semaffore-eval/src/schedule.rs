//! Scheduled rollout steps (port of `applyScheduledRolloutSteps`, `MergeSetOfRules` and `Rule.MergeRules`).

use semaffore_config::{
    Experimentation, Flag, ProgressiveRollout, ProgressiveRolloutStep, Rule, ScheduledStep,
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
        let mut merged = rule.progressive_rollout.take().unwrap_or_else(|| {
            Box::new(ProgressiveRollout {
                initial: Some(empty_step()),
                end: Some(empty_step()),
            })
        });
        if let Some(initial) = &rollout.initial {
            merge_step(&mut merged.initial, initial);
        }
        if let Some(end) = &rollout.end {
            merge_step(&mut merged.end, end);
        }
        rule.progressive_rollout = Some(merged);
    }
    if let Some(updated) = &update.percentage {
        let merged = rule.percentage.get_or_insert_with(Default::default);
        for (name, share) in updated {
            if *share < 0.0 {
                merged.remove(name);
            } else {
                merged.insert(name.clone(), *share);
            }
        }
    }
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
    let mut edited: Vec<String> = Vec::new();
    for rule in rules.iter_mut() {
        let Some(name) = rule.name.clone().filter(|n| !n.is_empty()) else {
            continue;
        };
        // the last update of that name wins, as the map of Go keeps the last one
        if let Some(update) = updates
            .iter()
            .rev()
            .find(|u| u.name.as_deref() == Some(name.as_str()))
        {
            merge_rule(rule, update);
            edited.push(name);
        }
    }
    for update in updates {
        let merged = update
            .name
            .as_deref()
            .is_some_and(|n| edited.iter().any(|e| e == n));
        if !merged {
            rules.push(update.clone());
        }
    }
}

/// Merge one step into the flag.
pub fn apply_step(flag: &mut Flag, step: &ScheduledStep) {
    let mut rules = flag.targeting.take().unwrap_or_default();
    merge_rules(&mut rules, step.targeting.as_deref().unwrap_or(&[]));
    flag.targeting = Some(rules);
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
        let target = flag.variations.get_or_insert_with(Default::default);
        for (name, value) in variations {
            target.insert(name.clone(), value.clone());
        }
    }
    if step.version.is_some() {
        flag.version.clone_from(&step.version);
    }
    if let Some(update) = &step.experimentation {
        let mut current = flag.experimentation.unwrap_or(Experimentation {
            start: None,
            end: None,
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
/// let flags = Flags::from_yaml(yaml)?;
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
