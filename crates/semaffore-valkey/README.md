# semaffore-valkey

Valkey `Store` (dynamic segments) and `UsageSink` (usage counters) adapter built on the official GLIDE client (`valkey-glide = "=0.10.0"`).

## Dependency boundary

- **Depends on**: `semaffore-breaker`, `semaffore-config`, `semaffore-core`, `valkey-glide`, `arc-swap`, `rustls`, `tokio-rustls`, `rustls-native-certs`, `rustls-webpki` (to name why a certificate was refused), `tokio` (`fs`, `macros`, `net`, `sync`, `time`).
- **Depended on by**: `semaffore`.
- **Excludes**: HTTP routes, S3, YAML parsing, and rule evaluation.

## Architecture diagram

```mermaid
flowchart TB
  Core["semaffore-core (Store & UsageSink + PassTrace)"] --> Store["ValkeyStore (connect.rs, connector.rs)"]
  Store --> Dial["dial.rs (valkey.dial root span + {fromFile} re-read)"]
  Dial --> Topo["topology.rs & slots.rs (standalone vs cluster primary map)"]
  Topo --> Shards["shards.rs (per-primary Shard isolation + cluster fallback)"]
  Shards --> Lookup["lookup.rs & transaction.rs (MULTI/EXEC, ACL fallback, SSCAN)"]
  Shards --> Usage["usage.rs & write.rs (transactional HINCRBY/ZADD/SET/GET)"]
  Lookup --> Valkey["Valkey standalone or cluster"]
  Usage --> Valkey
```

## Architecture decisions & module map

- **One batch per lookup call**: wraps segment lookups in `MULTI`/`EXEC` unless `atomic: false` (unset defaults to atomic, matching Semaphore).
- **Per-primary shard isolation**: on clusters, queries hash-slot primaries through per-node `Shard` clients (`shards.rs`) so one degraded node affects only its own slots; `MOVED`/`ASK` falls back through the cluster client and refreshes slots.
- **Snapshots & version keys**: reads snapshot sets via `SSCAN` pages of 1,000 members and explicit version keys with `GET`.
- **Live `{fromFile}` password rotation**: `connector.rs` / `dial.rs` re-read `{fromFile: PATH}` whenever a new client is built (`fromEnv`/`fromEnvB64` are read at startup only). A read of the file is given up after the connect timeout; while one is still stuck no other is started.
- **A silent node**: when the cluster client cannot be made again (it connects every node or none), the primaries are dialled one by one, as at the first connect. The login of the start check is tried at every configured address.
- **Documented async lock exception**: `Endpoint::rebuild` takes an async lock only after a request hits no primary (never on a healthy connection); the client it constructs is lazy and background dialing is bounded by the connect timeout.
- **Replica reads are for lookups only**: the relay itself reads from primaries. With `GlideOptions::read_from` the server is still asked whether it is a cluster, lookups follow the strategy, and `SSCAN`, `SCARD`, the version keys and the metadata go to the primary of each key (semaphore `isSnapshotCommand`): an `SSCAN` cursor belongs to one node, and replicas asked in turn give a part of the set with no error.
- **Read-only replica awareness**: writes refused by a read-only replica surface as typed `StoreError::ReadOnly` (never retried, logged once, counted). Read-only endpoints (for example Global Datastore secondaries) are supported via `read_only_endpoint`.
- **ACL fallback resilience**: when `HMGET`, `CLIENT ID`/`INFO`, `SET`, or `GET` (usage markers) are denied, logs once and degrades gracefully; when `MULTI`/`EXEC` is denied with `atomic` unset, falls back to plain calls and re-probes from 1 minute up to 15 minutes.
- **Start check (`probe.rs`)**: asks what Semaphore's asks, including `SMISMEMBER` (also in the `MULTI` probe) for a snapshot set. `SCARD` and `SSCAN` of a held lookup set, which Semaphore does not ask at the start, are tried after the check passed: a refusal gives one warning for the connection and does not fail the check. The holder keeps sending `SCARD` when the set is due, as Semaphore's does.
- **Scan on a migration target**: after a scan answered by the target of an unfinished slot migration, the source is asked once more, and unless it still redirects the scan is made again, so no partial or missing set is published. A key that goes back and leaves again within one scan is not detected.
- **Safe observability**: errors and logs never carry keys, member IDs, or credentials. Dials emit `valkey.dial` root client spans (failure class only, never error text); commands record `valkey_command_duration_seconds` and `valkey_command_errors`.

| Module | Responsibility |
| --- | --- |
| `src/lib.rs`, `src/errors.rs` | `ValkeyStore`, `GlideOptions`, error mapping to `StoreError` / `UsageError` |
| `src/connect.rs`, `src/connector.rs`, `src/dial.rs` | Connection lifecycle, `Endpoint::rebuild`, `{fromFile}` secret reload, `valkey.dial` span & retry waiter |
| `src/topology.rs`, `src/slots.rs`, `src/shards.rs` | Standalone/cluster detection, slot range table, per-primary `Shard` pool |
| `src/lookup.rs`, `src/transaction.rs`, `src/reply.rs`, `src/probe.rs`, `src/stall.rs` | Lookup batching, `MULTI`/`EXEC` fallback, reply decoding, `CLIENT ID`/`INFO` scan probe, `PING` stall check; when to make a client again and when to try a refused transaction are decided in `semaffore-breaker` |
| `src/usage.rs`, `src/write.rs` | Transactional usage counter writes, retention, and optional `SET`/`GET` delivery markers |

## Differences from Semaphore

- Uses the official `valkey-glide` Rust client rather than Go's `valkey-go`.
- Refuses a Valkey server certificate that is marked as a CA (`CA:TRUE`), self-signed or CA-signed: the TLS library does not take a CA certificate as a server certificate, Go does. The connection check names the cause.
- Refuses Valkey `sentinel` and `tls.serverName` (when TLS is enabled); ignores `pipelining` and `blockingPipeline` (GLIDE manages pipelining).
- Network retry only applies when `atomic: false` and `retry.attempts != 0`; uses a fixed internal pause bounded by `lookupTimeout` rather than `retry.attempts`/`retry.backoff` counts directly.
- Re-reads `{fromFile}` passwords on each new client.
- On a cluster one unanswered lookup starts the reconnect (Go: two calls in a row), and it goes on past `timeouts.connect` until the store answers: a breaker that opened sends nothing that would start another. It asks with commands of its own (`probe_of`), never with the lookups of a request; the decisions are in `semaffore-breaker`, and `recovery.rs` hands it the I/O.

## Testing & links

- Unit, contract, and emulator tests. A type's tables are split by binary only where a binary is needed: `tests/store.rs` (`ValkeyStore` with no server, so it runs without the `emulator` feature), `tests/valkey/store/` (`ValkeyStore` against a real server; `probe.rs` holds `probe` and the start check), `tests/reply.rs` and `tests/revival.rs` (their own log capture, against scripted servers). The others: `tests/valkey_store/data_contract.rs` (golden rows from `tools/golden/data_contract`), `tests/valkey_store/deadline.rs`, `tests/dial.rs`, `tests/layout.rs`, `tests/errors.rs`, `tests/slots.rs`, `tests/recovery.rs`, `tests/shards.rs`, `tests/valkey.rs` (the rig) with `tests/valkey/` (one module for each surface).
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md#segments) · [docs/dev/README.md](../../docs/dev/README.md).
