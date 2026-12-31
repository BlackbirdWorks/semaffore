//! Short forms over `semaffore-eval` that only tests call.

use semaffore_config::Flag;
use semaffore_eval::{PreparedFlag, Queries};

/// `flag` made ready from its first scheduled date on, as [`PreparedFlag::new_at`] the earliest time. `queries` holds
/// the parsed queries of its rules ([`Queries::for_flags`]).
///
/// ```
/// use semaffore_eval::Queries;
///
/// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
/// let queries = Queries::for_flags(flags.values());
/// let flag = semaffore_testhelpers::prepare_flag(flags["f"].clone(), &queries);
/// assert!(flag.is_prepared(0));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn prepare_flag(flag: Flag, queries: &Queries) -> PreparedFlag {
    PreparedFlag::new_at(flag, queries, i128::MIN)
}
