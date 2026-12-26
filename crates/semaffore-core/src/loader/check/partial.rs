//! The flag check of flags that were read without some of their values: a finding that a refused value alone would make
//! is not one of the file, and every other one is told.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;

use semaffore_config::{Flag, Rule, WRITTEN_TWICE};
use semaffore_eval::{FindingKind, FlagFinding};

/// The lists whose elements a finding names by their place.
const LISTS: [&str; 2] = ["targeting", "scheduledRollout"];

/// The key paths of the values that `faults` tell as not read.
pub(super) fn lost(faults: &[String]) -> Vec<String> {
    faults
        .iter()
        // of a repeated key, the first is read
        .filter(|fault| {
            let told = fault.rsplit_once(" at line ").map(|(told, _)| told);
            told.is_none_or(|told| !told.ends_with(WRITTEN_TWICE))
        })
        .filter_map(|fault| fault.split_once(": "))
        .map(|(path, _)| path.to_owned())
        .collect()
}

/// The paths of `lost` below the flag `name`: they stand together in the order of the set. A path of another flag of
/// `flags` whose name starts with this one and a dot is not one of them.
fn below<'a, T>(
    lost: &'a BTreeSet<String>,
    name: &str,
    flags: &BTreeMap<String, T>,
) -> BTreeSet<&'a str> {
    let above = format!("{name}.");
    let longer: Vec<&str> = flags
        .range::<str, _>((Bound::Included(above.as_str()), Bound::Unbounded))
        .map(|(other, _)| other.as_str())
        .take_while(|other| other.starts_with(&above))
        .collect();
    lost.range::<str, _>((Bound::Included(above.as_str()), Bound::Unbounded))
        .take_while(|path| path.starts_with(&above))
        .filter(|path| !longer.iter().any(|other| within(path, other)))
        .filter_map(|path| path.strip_prefix(&above))
        .collect()
}

/// The refused paths below one flag, indexed once for all of its findings.
#[derive(Default)]
struct Refused<'a> {
    paths: BTreeSet<&'a str>,
    /// For each list, how many elements are read before each refused one, in the order of the file.
    removed: HashMap<&'a str, Vec<usize>>,
    /// Whether a scheduled step has refused variations as a whole.
    step_variations: bool,
    /// The variations of scheduled steps that are refused.
    step_variation: BTreeSet<&'a str>,
    /// Whether a scheduled step has a refused date.
    step_date: bool,
}

impl<'a> Refused<'a> {
    fn new(paths: BTreeSet<&'a str>) -> Self {
        let mut refused = Self::default();
        for path in &paths {
            let element = path
                .strip_suffix(']')
                .and_then(|rest| rest.rsplit_once('['));
            if let Some((list, Ok(at))) = element.map(|(list, at)| (list, at.parse::<usize>())) {
                refused.removed.entry(list).or_default().push(at);
            }
            if path.starts_with("scheduledRollout[") {
                refused.step_variations |= path.ends_with(".variations");
                refused.step_date |= path.ends_with("].date");
                let marks = path.match_indices(".variations.");
                let names =
                    marks.filter_map(|(at, mark)| path.get(at.saturating_add(mark.len())..));
                refused.step_variation.extend(names);
            }
        }
        for places in refused.removed.values_mut() {
            places.sort_unstable();
            for (gone, place) in places.iter_mut().enumerate() {
                *place = place.saturating_sub(gone);
            }
        }
        refused.paths = paths;
        refused
    }

    /// The paths that start with `start`.
    fn starting<'s>(&'s self, start: &'s str) -> impl Iterator<Item = &'a str> + 's {
        self.paths
            .range::<str, _>((Bound::Included(start), Bound::Unbounded))
            .copied()
            .take_while(move |path| path.starts_with(start))
    }

    /// Whether `path`, or one around it, is refused.
    fn covered(&self, path: &str) -> bool {
        let around = path.match_indices(['.', '[']);
        self.paths.contains(path)
            || around
                .filter_map(|(at, _)| path.get(..at))
                .any(|part| self.paths.contains(part))
    }

    /// Whether `part`, or a value below it, is refused.
    fn holds(&self, part: &str) -> bool {
        self.paths.contains(part)
            || ['.', '[']
                .iter()
                .any(|mark| self.starting(&format!("{part}{mark}")).next().is_some())
    }

    /// The place in the file of the element of `list` that was read at `place`.
    fn written_place(&self, list: &str, place: usize) -> usize {
        let gone = self
            .removed
            .get(list)
            .map_or(0, |before| before.partition_point(|read| *read <= place));
        place.saturating_add(gone)
    }

    /// The place, in the list as it was read, of the element of `list` that `path` names by its place in the file.
    fn read_place(&self, list: &str, path: &str) -> Option<usize> {
        let at = path
            .strip_prefix(list)?
            .strip_prefix('[')?
            .strip_suffix(']')?;
        let written: usize = at.parse().ok()?;
        let Some(before) = self.removed.get(list) else {
            return Some(written);
        };
        // the refused element `i` stands at `before[i] + i` in the file, which grows with `i`
        let (mut low, mut high) = (0, before.len());
        while low < high {
            let middle = low.midpoint(high);
            match before.get(middle) {
                Some(read) if read.saturating_add(middle) < written => {
                    low = middle.saturating_add(1);
                }
                _ => high = middle,
            }
        }
        Some(written.saturating_sub(low))
    }
}

/// Whether `path` is `part` or stands below it.
fn within(path: &str, part: &str) -> bool {
    path.strip_prefix(part)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
}

/// Which findings are those of the file, given the values that are refused; asked of each in the order it is made.
pub(super) struct Standing<'a> {
    lost: &'a BTreeSet<String>,
    flags: &'a BTreeMap<String, Flag>,
    /// The flag of the last finding, and the refused paths below it.
    below: (String, Refused<'a>),
    /// The last finding judged, and its place in the file when it stands: the merged steps make the same one over and
    /// over.
    last: Option<(String, FindingKind, Option<String>)>,
    /// The refused values that have taken their finding of a missing date or variation.
    spent: BTreeSet<String>,
    /// What the refused shares of each step still take away.
    spare: BTreeMap<(String, String), Vec<FindingKind>>,
}

impl<'a> Standing<'a> {
    pub(super) fn new(lost: &'a BTreeSet<String>, flags: &'a BTreeMap<String, Flag>) -> Self {
        Self {
            lost,
            flags,
            below: (String::new(), Refused::default()),
            last: None,
            spent: BTreeSet::new(),
            spare: BTreeMap::new(),
        }
    }

    /// Whether `finding` is one of the file; its path gets the place the file writes.
    pub(super) fn stands(&mut self, finding: &mut FlagFinding) -> bool {
        if self.lost.is_empty() {
            return true;
        }
        if self.below.0 != finding.flag {
            let paths = Refused::new(below(self.lost, &finding.flag, self.flags));
            self.below = (finding.flag.clone(), paths);
            self.last = None;
        }
        let written = match &self.last {
            Some((path, kind, written)) if *path == finding.path && *kind == finding.kind => {
                written.clone()
            }
            _ => {
                let mut judged = finding.clone();
                let written = stands(&mut judged, &self.below.1).then_some(judged.path);
                self.last = Some((finding.path.clone(), finding.kind.clone(), written.clone()));
                written
            }
        };
        let Some(written) = written else {
            return false;
        };
        finding.path = written;
        !self.of_refused_step(finding) && !self.of_refused_share(finding)
    }

    /// Of the findings that a step lacks a date or a variation, one for each step whose value is refused: the reading
    /// left that value out, and the file writes it.
    fn of_refused_step(&mut self, finding: &FlagFinding) -> bool {
        let field = match finding.kind {
            FindingKind::ProgressiveDateRequired => "date",
            FindingKind::ProgressiveVariationRequired => "variation",
            FindingKind::NoVariations
            | FindingKind::NilVariationValue(_)
            | FindingKind::VariationTypeMismatch
            | FindingKind::NonFiniteNumber
            | FindingKind::NonStringKey
            | FindingKind::MissingDefaultRule
            | FindingKind::ImpossibleToReturnValue
            | FindingKind::SegmentInDefaultRule
            | FindingKind::MissingQuery
            | FindingKind::InvalidQuery(_)
            | FindingKind::InvalidJsonLogic
            | FindingKind::PercentagesEmpty
            | FindingKind::InvalidPercentage(_)
            | FindingKind::PercentageVariationUnknown(_)
            | FindingKind::PercentageSumZero
            | FindingKind::PercentageSumTooLarge(_)
            | FindingKind::ProgressiveStepsRequired
            | FindingKind::RolloutInitialNotLowerThanEnd
            | FindingKind::ProgressiveEndVariationUnknown(_)
            | FindingKind::ProgressiveInitialVariationUnknown(_)
            | FindingKind::InvalidVariation(_)
            | FindingKind::DuplicatedRuleName(_)
            | FindingKind::SpanHeader(_)
            | FindingKind::SpanMetadataKey
            | FindingKind::StepSpanAttributes
            | FindingKind::IncompleteMergedRollout => return false,
        };
        let rule = format!("{}.{}.progressiveRollout", finding.flag, finding.path);
        let refused = ["initial", "end"]
            .iter()
            .map(|step| format!("{rule}.{step}.{field}"))
            .find(|path| self.lost.contains(path) && !self.spent.contains(path));
        refused.is_some_and(|path| self.spent.insert(path))
    }

    /// A finding about the percentages of a scheduled step names the step, not the rule of it. One is taken away for
    /// each rule of the step that only its refused shares give that finding.
    fn of_refused_share(&mut self, finding: &FlagFinding) -> bool {
        if !matches!(
            finding.kind,
            FindingKind::PercentagesEmpty | FindingKind::PercentageSumZero
        ) || !finding.path.starts_with("scheduledRollout[")
        {
            return false;
        }
        let spare = self
            .spare
            .entry((finding.flag.clone(), finding.path.clone()))
            .or_insert_with(|| of_refused_shares(finding, &self.below.1, self.flags));
        let at = spare.iter().position(|kind| *kind == finding.kind);
        at.map(|at| spare.swap_remove(at)).is_some()
    }
}

/// Whether `finding` is one of the flag whose refused paths are `lost`; its path gets the place the file writes.
fn stands(finding: &mut FlagFinding, lost: &Refused<'_>) -> bool {
    if lost.paths.is_empty() {
        return true;
    }
    finding.path = written_path(&finding.path, lost);
    let rule = finding.path.as_str();
    // the rule, or one around it, or a value of the rule is refused
    let refused = |fields: &[&str]| {
        lost.covered(rule)
            || fields
                .iter()
                .any(|field| lost.holds(&format!("{rule}.{field}")))
    };
    // a variation is declared whatever its value is
    // a scheduled step, or one before it, can declare variations of its own
    let of_step = |name: &str| {
        rule.starts_with("scheduledRollout[")
            && (lost.step_variations || lost.step_variation.contains(name))
    };
    let variation = |name: &str| {
        lost.paths.contains("variations")
            || lost.paths.contains(format!("variations.{name}").as_str())
            || of_step(name)
    };
    let steps = ["initial", "end"].map(|step| format!("{rule}.progressiveRollout.{step}"));
    let step_lost = |field: &str| {
        steps
            .iter()
            .any(|step| lost.paths.contains(format!("{step}.{field}").as_str()))
    };
    match &finding.kind {
        FindingKind::MissingDefaultRule => !lost.holds("defaultRule"),
        FindingKind::MissingQuery => !refused(&["query"]),
        FindingKind::ImpossibleToReturnValue => {
            !refused(&["variation", "percentage", "progressiveRollout"])
        }
        FindingKind::ProgressiveStepsRequired => {
            !lost.covered(rule)
                && !lost
                    .paths
                    .contains(format!("{rule}.progressiveRollout").as_str())
                && !steps.iter().any(|step| lost.paths.contains(step.as_str()))
        }
        FindingKind::ProgressiveDateRequired | FindingKind::ProgressiveVariationRequired => {
            !lost.covered(rule)
        }
        FindingKind::RolloutInitialNotLowerThanEnd => {
            !step_lost("percentage") && !lost.covered(rule)
        }
        // told at the step, whose rules hold the rollout
        FindingKind::IncompleteMergedRollout => {
            !refused(&["percentage", "progressiveRollout"])
                // a step without a date is left out of the merge
                && !lost.step_date
                && !lost.starting(rule).any(|path| {
                    within(path, rule)
                        && path
                            .split('.')
                            .any(|part| part == "percentage" || part == "progressiveRollout")
                })
        }
        FindingKind::PercentagesEmpty | FindingKind::PercentageSumZero => {
            !refused(&["percentage", "progressiveRollout"])
        }
        FindingKind::NoVariations => !lost.holds("variations"),
        FindingKind::InvalidVariation(name)
        | FindingKind::PercentageVariationUnknown(name)
        | FindingKind::ProgressiveEndVariationUnknown(name)
        | FindingKind::ProgressiveInitialVariationUnknown(name) => !variation(name),
        FindingKind::NilVariationValue(_)
        | FindingKind::VariationTypeMismatch
        | FindingKind::NonFiniteNumber
        | FindingKind::NonStringKey
        | FindingKind::SegmentInDefaultRule
        | FindingKind::InvalidQuery(_)
        | FindingKind::InvalidJsonLogic
        | FindingKind::InvalidPercentage(_)
        | FindingKind::PercentageSumTooLarge(_)
        | FindingKind::DuplicatedRuleName(_)
        | FindingKind::SpanHeader(_)
        | FindingKind::SpanMetadataKey
        | FindingKind::StepSpanAttributes => true,
    }
}

/// What the rules of the step of `finding` that lack a refused share give for their percentages.
fn of_refused_shares(
    finding: &FlagFinding,
    lost: &Refused<'_>,
    flags: &BTreeMap<String, Flag>,
) -> Vec<FindingKind> {
    let step = format!("{}.", finding.path);
    let rules: BTreeSet<&str> = lost
        .starting(&step)
        .filter_map(|path| path.strip_prefix(step.as_str()))
        .filter_map(|rest| {
            let (rule, value) = rest.split_once('.')?;
            within(value, "percentage").then_some(rule)
        })
        .collect();
    let step = flags.get(&finding.flag).and_then(|flag| {
        let at = lost.read_place("scheduledRollout", &finding.path)?;
        flag.scheduled_rollout.as_ref()?.get(at)
    });
    let Some(step) = step else {
        return Vec::new();
    };
    let targeting = format!("{}.targeting", finding.path);
    rules
        .into_iter()
        .filter_map(|rule| {
            if rule == "defaultRule" {
                return step.default_rule.as_ref();
            }
            let at = lost.read_place(&targeting, &format!("{}.{rule}", finding.path))?;
            let rule = step.targeting.as_ref()?.get(at)?;
            (rule.disable != Some(true)).then_some(rule)
        })
        .filter_map(share_finding)
        .collect()
}

fn share_finding(rule: &Rule) -> Option<FindingKind> {
    let shares = rule.percentage.as_ref()?;
    if shares.is_empty() {
        return Some(FindingKind::PercentagesEmpty);
    }
    let zero = shares.values().all(|share| *share == 0.0);
    zero.then_some(FindingKind::PercentageSumZero)
}

/// `path` of a flag read without the refused elements of a list, with the place its element has in the file.
fn written_path(path: &str, lost: &Refused<'_>) -> String {
    let element = path.split_once('[').and_then(|(list, rest)| {
        let (at, tail) = rest.split_once(']')?;
        Some((list, at.parse::<usize>().ok()?, tail))
    });
    let Some((field, place, tail)) = element.filter(|(field, ..)| LISTS.contains(field)) else {
        return path.to_owned();
    };
    let written = lost.written_place(field, place);
    format!("{field}[{written}]{tail}")
}
