//! The sampler of the traces: one resolution that the tracer runs and `/info` reports (Go `samplerOf`).
//!
//! The file wins over `OTEL_TRACES_SAMPLER`. The name is read without case and spaces; an unknown name gives
//! `parentbased_always_on`, and a ratio that is not a number from 0 to 1 gives 1, as the Go SDK takes them.

use opentelemetry_sdk::trace;
use semaffore_config::Sampler;

const DEFAULT: &str = "parentbased_always_on";

/// Samplers of the specification that are not run here: their names are told.
const NOT_RUN: [&str; 3] = ["jaeger_remote", "parentbased_jaeger_remote", "xray"];

/// What is told in place of a setting that can be anything, a credential in the wrong variable too.
const NOT_KNOWN: &str = "not a known value";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    AlwaysOn,
    AlwaysOff,
    Ratio(f64),
    ParentAlwaysOn,
    ParentAlwaysOff,
    ParentRatio(f64),
}

/// The sampler the relay runs, and what `/info` says of it.
#[derive(Debug, Clone, PartialEq)]
pub struct SamplerChoice {
    kind: Kind,
    /// The sampler as it runs, for example `parentbased_traceidratio(0.3)`.
    pub name: String,
    /// `bootstrap` or `environment`.
    pub source: &'static str,
    /// The setting, when the sampler did not take it as it is. It is told in the log and in `/info`, so it holds only
    /// known sampler names and numbers: anything else is `not a known value` (semaphore tells it as written).
    pub configured: Option<String>,
}

impl SamplerChoice {
    /// The sampler of the file, else of the variable; none when neither is set (the default one runs).
    #[must_use]
    pub fn resolve(
        file: Option<Sampler>,
        variable: Option<&str>,
        argument: Option<&str>,
    ) -> Option<Self> {
        let (written, source) = match (file, variable) {
            (Some(kind), _) => (file_name(kind), "bootstrap"),
            (None, Some(name)) if !name.is_empty() => (name, "environment"),
            (None, _) => return None,
        };
        let arg = argument.map_or("", str::trim);
        let name = written.trim().to_ascii_lowercase();
        let (kind, ratio_ok) = match name.as_str() {
            "always_on" => (Kind::AlwaysOn, true),
            "always_off" => (Kind::AlwaysOff, true),
            "parentbased_always_on" => (Kind::ParentAlwaysOn, true),
            "parentbased_always_off" => (Kind::ParentAlwaysOff, true),
            "traceidratio" => {
                let (ratio, ok) = ratio_of(arg);
                (Kind::Ratio(ratio), ok)
            }
            "parentbased_traceidratio" => {
                let (ratio, ok) = ratio_of(arg);
                (Kind::ParentRatio(ratio), ok)
            }
            _ => {
                return Some(Self {
                    kind: Kind::ParentAlwaysOn,
                    name: DEFAULT.to_owned(),
                    source,
                    configured: Some(
                        NOT_RUN
                            .into_iter()
                            .find(|known| *known == name)
                            .unwrap_or(NOT_KNOWN)
                            .to_owned(),
                    ),
                });
            }
        };
        let shown = match kind {
            Kind::Ratio(ratio) | Kind::ParentRatio(ratio) => format!("{name}({})", shortest(ratio)),
            Kind::AlwaysOn | Kind::AlwaysOff | Kind::ParentAlwaysOn | Kind::ParentAlwaysOff => name,
        };
        Some(Self {
            kind,
            name: shown,
            source,
            // `written` is a known name here, whatever its case and spaces
            configured: (!ratio_ok).then(|| {
                let arg = if arg.len() <= 32 && arg.parse::<f64>().is_ok() {
                    arg
                } else {
                    NOT_KNOWN
                };
                format!("{written}({arg})")
            }),
        })
    }

    /// The sampler of the SDK that runs.
    #[must_use]
    pub fn sdk(&self) -> trace::Sampler {
        let parent = |inner| trace::Sampler::ParentBased(Box::new(inner));
        match self.kind {
            Kind::AlwaysOn => trace::Sampler::AlwaysOn,
            Kind::AlwaysOff => trace::Sampler::AlwaysOff,
            Kind::Ratio(ratio) => trace::Sampler::TraceIdRatioBased(ratio),
            Kind::ParentAlwaysOn => parent(trace::Sampler::AlwaysOn),
            Kind::ParentAlwaysOff => parent(trace::Sampler::AlwaysOff),
            Kind::ParentRatio(ratio) => parent(trace::Sampler::TraceIdRatioBased(ratio)),
        }
    }
}

const fn file_name(kind: Sampler) -> &'static str {
    match kind {
        Sampler::AlwaysOn => "always_on",
        Sampler::AlwaysOff => "always_off",
        Sampler::Traceidratio => "traceidratio",
        Sampler::ParentbasedAlwaysOn => DEFAULT,
        Sampler::ParentbasedAlwaysOff => "parentbased_always_off",
        Sampler::ParentbasedTraceidratio => "parentbased_traceidratio",
    }
}

/// The ratio of the argument and whether it was taken as written: 1 without an argument, and 1 for a bad one.
fn ratio_of(arg: &str) -> (f64, bool) {
    if arg.is_empty() {
        return (1.0, true);
    }
    match arg.parse::<f64>() {
        Ok(ratio) if (0.0..=1.0).contains(&ratio) => (ratio, true),
        Ok(_) | Err(_) => (1.0, false),
    }
}

/// The shortest text of a ratio, as Go `FormatFloat(v, 'g', -1, 64)` writes it.
fn shortest(ratio: f64) -> String {
    if ratio != 0.0 && ratio < 1e-4 {
        let text = format!("{ratio:e}");
        if let Some((mantissa, exponent)) = text.split_once('e')
            && let Some(digits) = exponent.strip_prefix('-')
        {
            return format!("{mantissa}e-{digits:0>2}");
        }
        return text;
    }
    ratio.to_string()
}
