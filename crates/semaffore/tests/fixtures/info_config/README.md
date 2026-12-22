The `config` object of `GET /info` of the Go relay `semaphore`, one file per state.

Recorded from a locally built relay, configured with `SEMAPHORE_CONFIG`, a file connection on a temporary directory,
`flagSets.pollInterval: 1s`, with the files that `tests/info_config.rs` writes: `fresh` at start, `changed` after the
flag file was edited, `invalid` after it was made unparsable, `repaired`, `sighup` after a reload of the bootstrap
with another log level, `invalid_set` and `removed_set` for the flag set file, `limit` with
`maxRequestsPerSecond: 50`, `two` with two sources on two connections.
