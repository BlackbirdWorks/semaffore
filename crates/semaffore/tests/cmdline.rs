//! The command line, with the rows of semaphore's `relayapp/internal/cmdline` tests, and the precedence of a flag over
//! its variable.

#![cfg(test)]

use std::ffi::OsString;
use std::path::PathBuf;

use rstest::rstest;
use semaffore::cmdline::{CommandLine, Flags, UsageError, parse, usage};
use semaffore::environment::{Environment, resolve};
use semaffore_config::Given;

fn os(text: &str) -> OsString {
    OsString::from(text)
}

fn unknown(flag: &str) -> UsageError {
    UsageError::UnknownFlag(flag.to_owned())
}

fn missing(flag: &str, value: &str) -> UsageError {
    UsageError::MissingValue {
        flag: flag.to_owned(),
        value: value.to_owned(),
    }
}

/// `TestParse_HelpAndVersion`: what is asked for, as (help, version).
#[rstest]
#[case::no_argument(&[], Ok((false, false)))]
#[case::long_version(&["--version"], Ok((false, true)))]
#[case::short_version(&["-v"], Ok((false, true)))]
#[case::version_after_the_config_flag(&["--config=/x.yaml", "--version"], Ok((false, true)))]
#[case::config_only(&["--config=/x.yaml"], Ok((false, false)))]
#[case::version_false(&["--version=false", "--config=/x.yaml"], Ok((false, false)))]
#[case::help_false_and_version(&["--help=false", "--version"], Ok((false, true)))]
#[case::help(&["--help"], Ok((true, false)))]
#[case::short_help(&["-h"], Ok((true, false)))]
#[case::help_and_version(&["--help", "--version"], Ok((true, true)))]
#[case::version_and_help(&["--version", "--help"], Ok((true, true)))]
#[case::short_flags_together(&["-vh"], Ok((true, true)))]
#[case::version_twice(&["-v", "-v"], Ok((false, true)))]
// semaphore refuses these two; a listed difference
#[case::short_version_false(&["-v=false"], Ok((false, false)))]
#[case::short_help_false(&["-h=false"], Ok((false, false)))]
#[case::the_last_help_counts(&["--help", "--help=NO"], Ok((false, false)))]
#[case::unknown_flag(&["--nope", "-v"], Err(unknown("--nope")))]
#[case::unknown_flag_after_help(&["--help", "--nope"], Err(unknown("--nope")))]
#[case::unknown_flag_with_a_value(&["--nope=x.yaml"], Err(unknown("--nope")))]
#[case::unknown_short_flag(&["-x"], Err(unknown("-x")))]
#[case::unknown_letter_after_a_short_flag(&["-hfoo"], Err(unknown("-f")))]
#[case::single_dash_long(&["-config=a"], Err(unknown("-c")))]
#[case::positional(&["serve"], Err(UsageError::UnexpectedArgument))]
#[case::second_value(&["--config", "a", "b"], Err(UsageError::UnexpectedArgument))]
#[case::a_dash(&["-"], Err(UsageError::UnexpectedArgument))]
#[case::an_empty_argument(&[""], Err(UsageError::UnexpectedArgument))]
#[case::check_after_a_flag(&["--config=a", "check"], Err(UsageError::UnexpectedArgument))]
#[case::the_end_of_the_flags(&["--"], Ok((false, false)))]
#[case::positional_after_the_end_of_the_flags(&["--", "a"], Err(UsageError::UnexpectedArgument))]
#[case::a_flag_after_the_end_of_the_flags(&["--", "--nope"], Err(UsageError::UnexpectedArgument))]
#[case::version_with_a_value_that_is_no_bool(
    &["--version=maybe"],
    Err(UsageError::NotBool("--version".to_owned()))
)]
#[case::version_with_an_empty_value(&["--version="], Err(UsageError::NotBool("--version".to_owned())))]
#[case::help_with_an_empty_value(&["--help="], Err(UsageError::NotBool("--help".to_owned())))]
#[case::help_with_a_value_that_is_no_bool(
    &["--help=x"],
    Err(UsageError::NotBool("--help".to_owned()))
)]
#[case::version_value_as_the_next_argument(&["--version", "false"], Err(UsageError::UnexpectedArgument))]
fn help_and_version(#[case] args: &[&str], #[case] want: Result<(bool, bool), UsageError>) {
    let got = parse(args.iter().copied()).map(|line| (line.help, line.version));
    assert_eq!(got, want);
}

mod parse {
    use super::{CommandLine, Flags, UsageError, missing, os, parse, rstest, unknown};

    /// `TestParse_Overrides` and `TestParse_ConfigValueStartingWithADash`.
    #[rstest]
    #[case::none(&[], Ok(Flags::default()))]
    #[case::config(&["--config", "/a.yaml"], Ok(Flags { config: Some(os("/a.yaml")), ..Flags::default() }))]
    #[case::config_value_starting_with_a_dash(
    &["--config", "-version.yaml"],
    Ok(Flags { config: Some(os("-version.yaml")), ..Flags::default() })
)]
    #[case::config_value_that_is_a_flag(
    &["--config", "--help"],
    Ok(Flags { config: Some(os("--help")), ..Flags::default() })
)]
    #[case::config_value_that_is_the_end_of_the_flags(
    &["--config", "--"],
    Ok(Flags { config: Some(os("--")), ..Flags::default() })
)]
    #[case::config_given_empty(&["--config="], Ok(Flags { config: Some(os("")), ..Flags::default() }))]
    #[case::log_level(&["--log-level=debug"], Ok(Flags { log_level: Some(os("debug")), ..Flags::default() }))]
    #[case::log_format(
    &["--log-format", "text"],
    Ok(Flags { log_format: Some(os("text")), ..Flags::default() })
)]
    #[case::listen(&["--listen=:8080"], Ok(Flags { listen: Some(os(":8080")), ..Flags::default() }))]
    #[case::ops_listen(
    &["--ops-listen=127.0.0.1:9"],
    Ok(Flags { ops_listen: Some(os("127.0.0.1:9")), ..Flags::default() })
)]
    #[case::cache_dir(&["--cache-dir=/var/s"], Ok(Flags { cache_dir: Some(os("/var/s")), ..Flags::default() }))]
    #[case::cache_dir_given_empty(&["--cache-dir="], Ok(Flags { cache_dir: Some(os("")), ..Flags::default() }))]
    #[case::cache_dir_value_as_the_next_argument(
    &["--cache-dir", "/var/s"],
    Ok(Flags { cache_dir: Some(os("/var/s")), ..Flags::default() })
)]
    #[case::cache_dir_given_as_an_empty_next_argument(
    &["--cache-dir", ""],
    Ok(Flags { cache_dir: Some(os("")), ..Flags::default() })
)]
    #[case::given_twice(
    &["--listen=:1", "--listen", ":2"],
    Ok(Flags { listen: Some(os(":2")), ..Flags::default() })
)]
    #[case::an_unknown_flag(&["--nope"], Err(unknown("--nope")))]
    #[case::version_is_not_an_override(
    &["--version", "--listen=:1"],
    Ok(Flags { listen: Some(os(":1")), ..Flags::default() })
)]
    #[case::config_without_its_value(&["--config"], Err(missing("--config", "FILE")))]
    #[case::listen_without_its_value(&["--listen"], Err(missing("--listen", "ADDR")))]
    #[case::cache_dir_without_its_value(&["--cache-dir"], Err(missing("--cache-dir", "DIR")))]
    fn overrides(#[case] args: &[&str], #[case] want: Result<Flags, UsageError>) {
        let got = parse(args.iter().copied()).map(|line: CommandLine| line.flags);
        assert_eq!(got, want);
    }
}

/// A path that is no text, after `prefix`.
fn not_utf8(prefix: &str) -> OsString {
    use std::os::unix::ffi::OsStringExt;
    let mut bytes = prefix.as_bytes().to_vec();
    bytes.extend_from_slice(b"/data/\xff");
    OsString::from_vec(bytes)
}

#[rstest]
#[case::as_two_arguments(vec![os("--cache-dir"), not_utf8("")])]
#[case::with_an_equals_sign(vec![not_utf8("--cache-dir=")])]
fn a_cache_dir_that_is_not_utf8_is_refused(#[case] args: Vec<OsString>) {
    assert_eq!(
        parse(args),
        Err(UsageError::NotUtf8("--cache-dir".to_owned()))
    );
}

#[rstest]
fn a_config_path_that_is_not_utf8_is_kept_byte_for_byte() {
    let value = not_utf8("");
    assert_eq!(
        parse([os("--config"), value.clone()]).map(|line| line.flags.config),
        Ok(Some(value))
    );
}

#[rstest]
#[case::unknown_flag(unknown("--nope"), "invalid command line: unknown flag --nope")]
#[case::positional(
    UsageError::UnexpectedArgument,
    "invalid command line: unexpected argument"
)]
#[case::missing_value(
    missing("--config", "FILE"),
    "invalid command line: --config: invalid command line: --config=FILE needs a value"
)]
#[case::not_a_bool(
    UsageError::NotBool("--version".to_owned()),
    "invalid command line: --version: bool value must be true, 1, yes, false, 0 or no"
)]
#[case::not_utf8(
    UsageError::NotUtf8("--cache-dir".to_owned()),
    "invalid command line: --cache-dir: value is not UTF-8"
)]
fn the_text_of_a_refusal(#[case] error: UsageError, #[case] want: &str) {
    assert_eq!(error.to_string(), want);
}

mod usage {
    use super::{rstest, usage};

    #[rstest]
    fn the_usage_is_the_one_of_semaphore() {
        assert_eq!(usage(), include_str!("fixtures/help.txt"));
    }
}

/// The config path, the listen address and the cache directory that are in force, each with where it came from.
type InForce = (Option<PathBuf>, Option<Given>, Option<Given>);

fn from_variable(value: &str, name: &str) -> Given {
    Given::new(value, format!("environment variable {name}"))
}

fn from_flag(value: &str, name: &str) -> Given {
    Given::new(value, format!("flag {name}"))
}

const VARIABLES: [(&str, &str); 3] = [
    ("SEMAPHORE_CONFIG", "v.yaml"),
    ("SEMAPHORE_LISTEN", "v:1"),
    ("SEMAPHORE_CACHE_DIR", "/v"),
];

#[rstest]
#[case::no_flag(
    &[],
    (
        Some("v.yaml".into()),
        Some(from_variable("v:1", "SEMAPHORE_LISTEN")),
        Some(from_variable("/v", "SEMAPHORE_CACHE_DIR")),
    )
)]
#[case::a_flag_wins(
    &["--config=f.yaml", "--listen=f:2", "--cache-dir=/f"],
    (Some("f.yaml".into()), Some(from_flag("f:2", "--listen")), Some(from_flag("/f", "--cache-dir")))
)]
#[case::an_empty_flag_leaves_the_variable_but_for_the_cache_dir(
    &["--config=", "--listen=", "--cache-dir="],
    (
        Some("v.yaml".into()),
        Some(from_variable("v:1", "SEMAPHORE_LISTEN")),
        Some(from_flag("", "--cache-dir")),
    )
)]
fn flags_over(#[case] args: &[&str], #[case] want: InForce) {
    let env = Environment::read(|name| {
        VARIABLES
            .iter()
            .find(|(variable, _)| *variable == name)
            .map(|(_, value)| (*value).to_owned())
    });
    let got = parse(args.iter().copied())
        .unwrap()
        .flags
        .over(resolve(&env));
    assert_eq!(
        (got.config, got.overrides.listen, got.overrides.cache_dir),
        want
    );
}
