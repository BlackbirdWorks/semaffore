//! The `retry` block of a Valkey connection (semaphore `TestConnection_Retry`): attempts 0 to 10 and a backoff up to
//! 10s are accepted, a value past a bound is refused at its path.

use rstest::rstest;
use semaffore_config::Connection;

const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n  c:\n    type: valkey\n    addresses: [\"cache.example.com:6379\"]\n";

type Block = Option<(Option<i64>, Option<std::time::Duration>)>;

fn read(retry: &str) -> Result<Block, String> {
    let bootstrap =
        semaffore_testhelpers::bootstrap(&format!("{HEAD}{retry}")).map_err(|e| e.to_string())?;
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("c") else {
        return Err("no valkey connection".to_owned());
    };
    Ok(conn
        .retry
        .map(|r| (r.attempts, r.backoff.map(semaffore_config::Duration::get))))
}

#[rstest]
#[case::absent("", Ok(None))]
#[case::empty_block("    retry: {}\n", Ok(Some((None, None))))]
#[case::attempts_0("    retry: {attempts: 0}\n", Ok(Some((Some(0), None))))]
#[case::the_bounds("    retry: {attempts: 10, backoff: 10s}\n", Ok(Some((Some(10), Some(std::time::Duration::from_secs(10))))))]
#[case::attempts_past_the_bound(
    "    retry: {attempts: 11}\n",
    Err("connections.c.retry.attempts: invalid value: expected an integer from 0 to 10",)
)]
#[case::backoff_past_the_bound(
    "    retry: {backoff: 11s}\n",
    Err("connections.c.retry.backoff: invalid value: expected a duration of at most 10s",)
)]
fn from_yaml_with_the_retry_block_is_checked_against_its_bounds(
    #[case] retry: &str,
    #[case] want: Result<Block, &str>,
) {
    assert_eq!(read(retry), want.map_err(str::to_owned));
}
