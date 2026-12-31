//! What a flag says, written into a [`Framed`] stream. Every struct is taken apart with no rest pattern, so a new field
//! does not compile until it is written here or named as left out.

use yaml_serde::Value;

use super::{
    Experimentation, Flag, Metadata, OnError, ProgressiveRollout, ProgressiveRolloutStep, Rule,
    ScheduledStep, Variations,
};
use crate::{Framed, UtcTime};

impl Flag {
    /// Write everything of the flag that can reach an answer. Floats are written by their bits, so a NaN or an infinity
    /// (which JSON can not carry) is written too.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Flags, Framed};
    ///
    /// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}}\ng: {variations: {a: 2}}")?.0;
    /// let digest = |key: &str| {
    ///     let mut framed = Framed::new("flag");
    ///     flags.0[key].frame(&mut framed);
    ///     framed.finish()
    /// };
    /// assert_ne!(digest("f"), digest("g"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn frame(&self, out: &mut Framed) {
        let Self {
            variations,
            targeting,
            bucketing_key,
            default_rule,
            experimentation,
            scheduled_rollout,
            track_events,
            disable,
            version,
            metadata,
            // no evaluation reads the converter, and the span attributes reach spans alone
            converter: _,
            span_attributes: _,
        } = self;
        out.option(variations.as_ref(), variations_of);
        out.option(targeting.as_deref(), rules);
        out.option(bucketing_key.as_deref(), Framed::text);
        out.option(default_rule.as_ref(), rule);
        out.option(experimentation.as_ref(), experiment);
        out.option(scheduled_rollout.as_deref(), steps);
        out.option(*track_events, Framed::truth);
        out.option(*disable, Framed::truth);
        out.option(version.as_deref(), Framed::text);
        out.option(metadata.as_ref(), metadata_of);
    }
}

fn entries<'a>(out: &mut Framed, held: impl ExactSizeIterator<Item = (&'a str, &'a Value)>) {
    out.count(held.len());
    for (name, value) in held {
        out.text(name);
        free(out, value);
    }
}

fn variations_of(out: &mut Framed, variations: &Variations) {
    let Variations(held) = variations;
    entries(out, held.iter().map(|(name, value)| (name.as_str(), value)));
}

fn metadata_of(out: &mut Framed, metadata: &Metadata) {
    let Metadata(held) = metadata;
    entries(out, held.iter().map(|(name, value)| (name.as_str(), value)));
}

/// A value of the user, in the order it was read.
fn free(out: &mut Framed, value: &Value) {
    match value {
        Value::Null => out.tag(b'n'),
        Value::Bool(value) => out.truth(*value),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                out.signed(value.into());
            } else if let Some(value) = number.as_u64() {
                out.number(value);
            } else {
                out.option(number.as_f64(), Framed::float);
            }
        }
        Value::String(value) => out.text(value),
        Value::Sequence(items) => {
            out.tag(b'[');
            out.count(items.len());
            for item in items {
                free(out, item);
            }
        }
        Value::Mapping(held) => {
            out.tag(b'{');
            out.count(held.len());
            for (key, value) in held {
                free(out, key);
                free(out, value);
            }
        }
        Value::Tagged(tagged) => {
            out.tag(b'!');
            out.text(&tagged.tag.to_string());
            free(out, &tagged.value);
        }
    }
}

fn rules(out: &mut Framed, held: &[Rule]) {
    out.count(held.len());
    for held in held {
        rule(out, held);
    }
}

fn rule(out: &mut Framed, rule: &Rule) {
    let Rule {
        name,
        query,
        variation,
        percentage,
        progressive_rollout,
        disable,
        on_error,
    } = rule;
    out.option(name.as_deref(), Framed::text);
    out.option(query.as_deref(), Framed::text);
    out.option(variation.as_deref(), Framed::text);
    out.option(percentage.as_ref(), |out, shares| {
        out.count(shares.len());
        for (name, share) in shares {
            out.text(name);
            out.float(*share);
        }
    });
    out.option(progressive_rollout.as_deref(), progressive);
    out.option(*disable, Framed::truth);
    out.option(*on_error, |out, on_error| {
        out.tag(match on_error {
            OnError::Skip => b's',
            OnError::Match => b'm',
        });
    });
}

fn progressive(out: &mut Framed, rollout: &ProgressiveRollout) {
    let ProgressiveRollout { initial, end } = rollout;
    out.option(initial.as_ref(), progressive_step);
    out.option(end.as_ref(), progressive_step);
}

fn progressive_step(out: &mut Framed, step: &ProgressiveRolloutStep) {
    let ProgressiveRolloutStep {
        variation,
        percentage,
        date,
    } = step;
    out.option(variation.as_deref(), Framed::text);
    out.option(*percentage, Framed::float);
    out.option(*date, time);
}

fn time(out: &mut Framed, time: UtcTime) {
    out.signed(time.unix_nanos());
}

fn experiment(out: &mut Framed, window: &Experimentation) {
    let Experimentation { start, end } = window;
    out.option(*start, time);
    out.option(*end, time);
}

fn steps(out: &mut Framed, held: &[ScheduledStep]) {
    out.count(held.len());
    for held in held {
        step(out, held);
    }
}

fn step(out: &mut Framed, step: &ScheduledStep) {
    let ScheduledStep {
        variations,
        targeting,
        bucketing_key,
        default_rule,
        experimentation,
        scheduled_rollout,
        track_events,
        disable,
        version,
        metadata,
        // a step with the block is refused at load
        span_attributes: _,
        date,
    } = step;
    out.option(variations.as_ref(), variations_of);
    out.option(targeting.as_deref(), rules);
    out.option(bucketing_key.as_deref(), Framed::text);
    out.option(default_rule.as_ref(), rule);
    out.option(experimentation.as_ref(), experiment);
    out.option(scheduled_rollout.as_deref(), steps);
    out.option(*track_events, Framed::truth);
    out.option(*disable, Framed::truth);
    out.option(version.as_deref(), Framed::text);
    out.option(metadata.as_ref(), metadata_of);
    out.option(*date, time);
}
