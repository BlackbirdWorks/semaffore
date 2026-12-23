//! The `retry` block of a Valkey connection (semaphore `TestConnection_Retry`): attempts 0 to 10 and a backoff up to
//! 10s are accepted, a value past a bound is refused at its path.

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

#[test]
fn the_retry_block_is_checked_against_its_bounds() {
    struct Row {
        name: &'static str,
        retry: &'static str,
        want: Result<Block, &'static str>,
    }
    let rows = [
        Row {
            name: "absent",
            retry: "",
            want: Ok(None),
        },
        Row {
            name: "empty block",
            retry: "    retry: {}\n",
            want: Ok(Some((None, None))),
        },
        Row {
            name: "attempts 0",
            retry: "    retry: {attempts: 0}\n",
            want: Ok(Some((Some(0), None))),
        },
        Row {
            name: "the bounds",
            retry: "    retry: {attempts: 10, backoff: 10s}\n",
            want: Ok(Some((Some(10), Some(std::time::Duration::from_secs(10))))),
        },
        Row {
            name: "attempts past the bound",
            retry: "    retry: {attempts: 11}\n",
            want: Err(
                "connections.c.retry.attempts: invalid value: expected an integer from 0 to 10",
            ),
        },
        Row {
            name: "backoff past the bound",
            retry: "    retry: {backoff: 11s}\n",
            want: Err(
                "connections.c.retry.backoff: invalid value: expected a duration of at most 10s",
            ),
        },
    ];
    for row in rows {
        let got = read(row.retry);
        let want = row.want.map_err(str::to_owned);
        assert_eq!(got, want, "{}", row.name);
    }
}
