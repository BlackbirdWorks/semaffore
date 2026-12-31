//! The settings of the polling of a flag source.

use std::time::Duration;

use rstest::rstest;
use semaffore_config::FlagSets;
use semaffore_loader::PollSettings;

fn settings(interval: u64, jitter: f64) -> PollSettings {
    PollSettings {
        interval: Duration::from_secs(interval),
        jitter,
        backoff_max: Duration::from_secs(300),
    }
}

#[rstest]
#[case::no_block(None, settings(60, 0.1))]
#[case::an_empty_block(Some("{}"), settings(60, 0.1))]
#[case::both_given(Some(r#"{"pollInterval":"30s","jitter":0.5}"#), settings(30, 0.5))]
#[case::no_jitter(Some(r#"{"jitter":0}"#), settings(60, 0.0))]
#[case::a_jitter_of_one_is_left_out(Some(r#"{"jitter":1}"#), settings(60, 0.1))]
#[case::a_negative_jitter_is_left_out(Some(r#"{"jitter":-0.5}"#), settings(60, 0.1))]
fn from_bootstrap(
    #[case] block: Option<&str>,
    #[case] want: PollSettings,
) -> Result<(), Box<dyn std::error::Error>> {
    let block = block.map(serde_json::from_str::<FlagSets>).transpose()?;
    assert_eq!(PollSettings::from_bootstrap(block.as_ref()), want);
    Ok(())
}

#[rstest]
#[case::the_longest_is_five_seconds(settings(60, 0.1), 1.0, 5_000)]
#[case::a_part_of_it(settings(60, 0.1), 0.5, 2_500)]
#[case::no_more_than_the_interval(settings(2, 0.1), 1.0, 2_000)]
#[case::a_unit_over_one(settings(60, 0.1), 7.0, 5_000)]
#[case::a_unit_under_zero(settings(60, 0.1), -1.0, 0)]
#[case::the_jitter_off(settings(60, 0.0), 1.0, 0)]
fn start_phase(#[case] settings: PollSettings, #[case] unit: f64, #[case] millis: u64) {
    assert_eq!(settings.start_phase(unit), Duration::from_millis(millis));
}

#[rstest]
#[case::a_good_pass_in_the_middle(0.5, 0, 0.5, 60_000)]
#[case::spread_down(0.5, 0, 0.0, 30_000)]
#[case::spread_up(0.5, 0, 1.0, 90_000)]
#[case::the_first_failure_doubles(0.5, 1, 1.0, 120_000)]
#[case::the_jitter_takes_up_to_half(0.5, 1, 0.0, 60_000)]
#[case::the_cap(0.5, 3, 1.0, 300_000)]
#[case::many_failures_stay_at_the_cap(0.5, u32::MAX, 1.0, 300_000)]
#[case::exact_without_jitter(0.0, 0, 1.0, 60_000)]
#[case::exact_after_a_failure_without_jitter(0.0, 1, 0.0, 120_000)]
fn delay(#[case] jitter: f64, #[case] failures: u32, #[case] unit: f64, #[case] millis: u64) {
    assert_eq!(
        settings(60, jitter).delay(failures, unit),
        Duration::from_millis(millis)
    );
}

#[rstest]
#[case::five_minutes_at_least(1, 300)]
#[case::five_minutes_for_the_default(60, 300)]
#[case::five_intervals_of_a_long_one(120, 600)]
fn pass_timeout(#[case] interval: u64, #[case] want: u64) {
    assert_eq!(
        settings(interval, 0.1).pass_timeout(),
        Duration::from_secs(want)
    );
}
