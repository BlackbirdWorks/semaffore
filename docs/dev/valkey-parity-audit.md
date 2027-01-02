# Valkey and breaker parity audit

Side-by-side audit of `semaffore`'s Valkey segment, breaker/recovery, and Valkey usage exporter paths against `BlackbirdWorks/semaphore`.

## Scope and baseline

- Semaffore baseline: `main` at `60c2af12` (`crates/semaffore-valkey`, `crates/semaffore-breaker`, `crates/semaffore-usage`, `crates/semaffore-core/src/segments/meta/reads.rs`).
- Semaphore reference: `BlackbirdWorks/semaphore` `main` at `594ce53` (`modules/core/segment/valkeysegment`, `modules/core/segment/redisproto`, `modules/core/segment/resolver/internal/breaker`, `exporter/valkeyexporter`, `exporter/kvusage`, `exporter/data_exporter.go`).
- Client crate inspected: `valkey-glide` `0.10.0` (`glide-core` `0.3.0`, `glide-core-engine` `0.2.0`).
- Differences already listed in [Differences from Semaphore](../userguide/reference/differences-from-semaphore.md) are classified separately rather than re-filed.
- No defects were fixed in this audit PR; each verified port defect was filed as its own GitHub issue.

## Port defects filed

| Issue | Severity | Area | Rust (`60c2af12`) | Go (`semaphore`) | Summary |
| --- | --- | --- | --- | --- | --- |
| [#563](https://github.com/BlackbirdWorks/semaffore/issues/563) | Critical | Remake / shards | `stall.rs:269-275`, `connector.rs:281-294`, `shards.rs:380-408, 412-434, 457-490`, `recovery.rs:110-133`, `semaffore-breaker/src/recovery.rs:414-445, 501-508` | `hold.go:222-260` | `Remaker::make` -> `node_by_node` -> `Shards::seed` passes `previous = None`, tears down all healthy shards every ~10 s, duplicates `Recovery` probes, and swaps in a lazy cluster client |
| [#564](https://github.com/BlackbirdWorks/semaffore/issues/564) | High | Recovery / lookup | `lookup/send.rs:371-376, 410-425`, `errors.rs:171-189, 259-268`, `recovery.rs:76-90`, `semaffore-breaker/src/recovery.rs:373-405` | `transport.go` | `MULTI`/`EXEC` returning `CLUSTERDOWN` (or `MOVED`/`ASK` off the per-shard path or on resend) as `GlideError` breaks `Recovery` node tracking and skips `shards.doubt()` |
| [#565](https://github.com/BlackbirdWorks/semaffore/issues/565) | High | Recovery / auth | `recovery.rs:190-211`, `lookup/send.rs:77-93, 221-224`, `semaffore-breaker/src/recovery.rs:452-474` | `provider.go` | `Reconnect::probe` never calls `refused_redial` on `Connection in recovery`, and `Recovery::served` skips clearing `asked` while `RUNNING` |
| [#566](https://github.com/BlackbirdWorks/semaffore/issues/566) | High | Stall detection | `stall.rs:58-74, 142-147`; `glide-core-engine` `cluster_routing.rs:602, 707`, `cluster_async/mod.rs:2493-2509` | `valkey-go` per-node close | Pre-remake `PING` (`answers()`) queries only `AllPrimaries` (`AllSucceeded`) and treats `NOPERM` as alive |
| [#567](https://github.com/BlackbirdWorks/semaffore/issues/567) | High | Slot refresh | `shards.rs:194-196, 436-455`, `recovery.rs:227-239` | `hold.go:222-260` | `Shards::read` queries known shards sequentially in arbitrary `HashMap` order, stalling slot refresh and breaker revival |
| [#568](https://github.com/BlackbirdWorks/semaffore/issues/568) | High | Shards / retry | `shards.rs:111-114`, `errors.rs:259-268`, `lookup/send.rs:410-418` | `transport.go` | `Shard::send` returns `GlideError::Timeout("connection refused")` when down (wrong class), and `batch_retry` retries `Unavailable`, `Unreached`, and `Timeout` alike |
| [#569](https://github.com/BlackbirdWorks/semaffore/issues/569) | High | Probe / startup | `probe.rs:30-40, 127-155, 192-216, 298-359`, `connector.rs:281-294`; `glide-core-engine` `cluster_routing.rs:602, 707` | `init.go:68-94` | `PING`, `probe`, and `init_plan` bypass `endpoint.shards`, and GLIDE fans `PING` to `AllPrimaries`, breaking single-shard-down startup |
| [#570](https://github.com/BlackbirdWorks/semaffore/issues/570) | High | Polling / meta | `lookup/port.rs:160-236`, `lookup/send.rs:236-270` | `meta.go:140-205` | `watch`, `metadata`, `version`, and `size` send an unsplit `Via::Cluster` pipeline (and `.try_collect()` fails whole batch), breaking polling cluster-wide when one shard is down |
| [#571](https://github.com/BlackbirdWorks/semaffore/issues/571) | Medium | Snapshots | `lookup.rs:169-180, 505-532`, `shards.rs:351-358` | `snapshot.go:381-390, 429-468` | `scan_owner` uses non-blocking `claim_now()` on `MOVED` retry, burning all `SCAN_ATTEMPTS` while `start_reload` holds `LoadGate` |
| [#572](https://github.com/BlackbirdWorks/semaffore/issues/572) | Medium | Shards / refresh | `shards.rs:362-375, 468-473, 513-521`, `connector.rs:395-401`, `lookup/send.rs:487` | `provider.go:441-445` | `Shards::load` clears `stale` unconditionally after a successful load (can erase a concurrent `doubt()` or strand a missing shard), and `values()` does not refresh `table = None` while `stale` is `false` |
| [#573](https://github.com/BlackbirdWorks/semaffore/issues/573) | Medium | Lookup dispatch | `lookup/send.rs:575-580, 609-630` | `transport.go:296-308, 851-874` | `plain_groups` and `node_group` redirect retries lack `MAX_CLUSTER_CONCURRENCY` cap and never coalesce `None` owners |
| [#574](https://github.com/BlackbirdWorks/semaffore/issues/574) | Medium-High | Timeouts | `connect.rs:217-222, 534`, `lib.rs:72-73`, `semaffore-config/src/connection/valkey.rs:292-308` | `options.go:142-148`, `provider.go:373-376` | When `timeouts.io` is unset and `default_io_timeout` is `None` (exporters set 30 s in `wire/exporters.rs:106`), `io_timeout_of` hardcodes `1s` instead of `min(max(lookupTimeout * 10, 1s), 60s)` |
| [#575](https://github.com/BlackbirdWorks/semaffore/issues/575) | Medium | Dial / topology | `connector.rs:306-312, 361-390, 414-424`, `shards.rs:386-390`, `topology.rs:73-86`, `probe.rs:127-137` | `init.go` | `Dial::step` spends up to 5× `connect_timeout` on a silent endpoint (exceeding `dialed()`'s 3× bound) and `topology::is_cluster` probes seeds sequentially |
| [#576](https://github.com/BlackbirdWorks/semaffore/issues/576) | Low-Medium | Replica switch | `lib.rs:305-343`, `lookup/send.rs:231` | Mutex-guarded state | `Endpoint::to_static` unlocked fast-path race between `client.store` and `read_only.store(true, Relaxed)` |
| [#577](https://github.com/BlackbirdWorks/semaffore/issues/577) | Low | Dial wait | `lib.rs:467-470`, `connect.rs:651`, `connector.rs:182-190`, `semaffore/src/wire.rs:353` | `provider.go` | `with_call_timeout` clamps `lookup_timeout` without updating `phases.wait` |
| [#578](https://github.com/BlackbirdWorks/semaffore/issues/578) | Low | TLS spans | `stall.rs:208-228` | `valkeydial` | `Remaker::make_node` passes `roots = None` to `Dial::of`, misclassifying TLS remake failures as `timeout` |
| [#579](https://github.com/BlackbirdWorks/semaffore/issues/579) | High | Core / metadata | `semaffore-core/src/segments/meta/reads.rs:596-607` | `meta.go:187-190, 313-341` | `forget_denied` clears `FormatUnsupported` on `HMGET` `NOPERM`, unblocking incompatible format-2 segments |
| [#580](https://github.com/BlackbirdWorks/semaffore/issues/580) | Critical | Usage / ACL | `usage.rs:651-711`, `write.rs:32-71`, `errors.rs:373-388`, `semaffore-usage/src/flush.rs:881-886`; `glide-core-engine` `aio/multiplexed_connection.rs:440-467` | `exporter.go:167-180, 255-275`, `engine.go:400, 454-462, 480-495`, `judge.go:53-55, 144-179` | Missing `MULTI`/`DISCARD` probe and `MULTI`-refusal handling lets Valkey execute writes outside a transaction while Rust reports all counts as dropped/lost |
| [#581](https://github.com/BlackbirdWorks/semaffore/issues/581) | Critical | Usage / markers | `usage.rs:666-674`, `errors.rs:347-360` | `judge.go:57-59, 113-127` | Marker `NOPERM` fallback fails on key-pattern ACLs (`:m:*` omitted), permanently dropping 100% of usage counts |
| [#582](https://github.com/BlackbirdWorks/semaffore/issues/582) | High | Usage / cluster | `write.rs:60, 81, 100`, `lookup/send.rs:146-159, 176-206`, `connector.rs:281-294`, `stall.rs:269-275` | `exporter.go:212-246` | `write.rs` bypasses per-node `shards` (`Via::Cluster`), so one silent shard triggering `node_by_node` breaks usage exports for all healthy shards |
| [#583](https://github.com/BlackbirdWorks/semaffore/issues/583) | High | Usage / retries | `write.rs:54-71`, `usage.rs:708-710`, `connect.rs:217-222`; `glide-core-engine` `types.rs:1276-1286`, `cluster_client.rs:75, 89-95`, `glide-core` `client/mod.rs:65, 2811` | `exporter.go:212-246`, `judge.go:70-72, 78-80, 94-96` | GLIDE internally retries cluster `MULTI`/`EXEC` 3× (≥ 3.84 s) on `READONLY`/`TRYAGAIN`/`CLUSTERDOWN`/`MASTERDOWN`, turning them into `WriteError::Lost` when `timeouts.io` or remaining budget < ~4 s |
| [#584](https://github.com/BlackbirdWorks/semaffore/issues/584) | High | Usage / flush | `errors.rs:382`, `usage.rs:707`, `semaffore-usage/src/flush.rs:745-782`, `flush/drive.rs:623-629` | `engine.go:522-550`, `chunks.go:232-246` | With `onExhausted: keep` (default) or at the flush deadline, a retryable error (`TRYAGAIN`/`CLUSTERDOWN`/`LOADING`/`MASTERDOWN`/`OOM`) aborts the entire flush (`Sent::Stop`), starving healthy shards |
| [#585](https://github.com/BlackbirdWorks/semaffore/issues/585) | Medium | Usage / deadline | `semaffore-usage/src/flush.rs:36, 97-109, 159-195, 895-897`, `flush/drive.rs:595-600` | `data_exporter.go:123-125`, `pipeline.go:179` | `FlushSettings.timeout` is hardcoded to `30s`, silently capping `retry.maxElapsed > 30s` |
| [#586](https://github.com/BlackbirdWorks/semaffore/issues/586) | Low | Usage / status | `semaffore-usage/src/flush.rs:869-880, 934-946` | `judge.go:189-194`, `chunks.go:232-254` | `Flusher::send` does not clear `read_only` (or set `delivered`) on `UsageError::PartlyRefused` |

## Additional embedded-API note (not filed for ElastiCache cluster)

- `Link::standalone_config` (`crates/semaffore-valkey/src/connect.rs:446-458`) drops `self.addresses[1..]` via `split_first()`, unlike `cluster_config` (`connect.rs:400-414`). This affects `Topology::DetectOrSingle` when an embedder sets `GlideOptions::read_from` on a non-cluster primary/replica pair (`crates/semaffore-valkey/src/topology.rs:19-21, 73-86`). No cluster issue was filed because the relay itself never sets `GlideOptions::read_from` and config validation forbids `forceSingleClient` with multiple addresses (`semaffore-config/src/connection/valkey.rs`).

## Detailed notes by area

### Segment lookups, breaker, recovery, and stall handling

- **Single-shard blackhole remake (#563)**: `Shards::seed` builds every shard from scratch with `previous = None`, discarding healthy connections every ~10 s and minting new `Arc<Shard>` pointer addresses that defeat deduplication in `Recovery::heard`. `Endpoint::node_by_node` replaces `endpoint.client` with a lazy `GlideClusterClient`, so subsequent non-lookup cluster calls attempt to dial all nodes including the silent shard.
- **Transaction redirects and recovery (#564)**: On the per-shard `Via::Slot` path, `MOVED` and `ASK` become `Sent::Redirected` (`shards.rs:136-137, 535-539`), which calls `shards.doubt()` and resends through the cluster client (`lookup/send.rs:190-193`). The defect applies when an atomic `MULTI`/`EXEC` returns `CLUSTERDOWN`, when there is no shard client (`Via::Cluster`), or when the cluster resend fails with `MOVED`, `ASK`, or `CLUSTERDOWN` as a `GlideError`: `once()` calls `slot_lost()` without recording the failed shard and returns `StoreError::Protocol`, `batch_retry` returns early before `shards.doubt()` and `note(false)`, and `looked()` maps `StoreError::Protocol` to `Looked::Failed`.
- **Credential rotation recovery (#565)**: On a cluster using a file-backed credential (`fromFile`), `Reconnect::probe` clears `call.remake` for non-timeout errors without calling `refused_redial`, while `Recovery::served` skips removing healthy serving nodes from `asked` while `RUNNING` is set.
- **Stall pre-remake `PING` (#566)**: `glide-core-engine` routes `PING` to `AllPrimaries` with `ResponsePolicy::AllSucceeded` and awaits `try_join_all`. A `NOPERM` from a healthy primary satisfies `reply_code(&err).is_some()` and aborts remake; with replica reads, `PING` never queries replicas.
- **Sequential slot refresh (#567)**: Because `takes_no_connection` matches only `Class::Refused`, silent shards remain `!is_down()`. `Shards::read` iterates `table.shards.values()` sequentially, adding `io_timeout` per silent shard before reaching a healthy node.
- **Down-shard error classification and retries (#568)**: Two separate faults in `Shard::send` and `batch_retry`. First, `Shard::send` (`shards.rs:111-114`, not `Shard::is_down()` which returns `bool`) returns `GlideError::Timeout("connection refused")`, misclassifying `ECONNREFUSED` as `StoreError::Timeout` instead of `StoreError::Unavailable`. Second, `batch_retry` (`lookup/send.rs:410-418`) retries `Unavailable`, `Unreached`, and `Timeout` alike, so changing the class alone would still retry until `lookup_timeout` unless `batch_retry` also stops on down shards.
- **Single-shard-down startup and polling (#569, #570)**: `ping()`, `dialed()`, `probe_each_command()`, `probe_transaction()`, `probe_meta()`, and `primary_read()` route through `endpoint.client` instead of `endpoint.shards`; with replica reads, `primary_read()` uses `.try_collect()` and fails on the first shard error.
- **Scan retries, stale flag, and concurrency caps (#571, #572, #573)**: `scan_owner` uses non-blocking `claim_now()` on `MOVED` retries; `Shards::load` clears `stale` unconditionally after a successful load (`shards.rs:369-373`), which can erase a `doubt()` raised while the load ran or strand a shard whose client failed to connect (and when initial `Dial::connected` leaves `table = None` with `stale = false`, `values()` does not refresh until a later timeout at `lookup/send.rs:416`, a scan with no owner at `lookup.rs:517-518`, or recovery at `recovery.rs:227-239` triggers one); `plain_groups` never coalesces `None` owners and lacks `MAX_CLUSTER_CONCURRENCY` capping alongside `node_group` redirect retries.
- **Timeouts, dialing, switchover race, and TLS spans (#574, #575, #576, #577, #578)**: When `timeouts.io` is unset and `options.default_io_timeout` is `None` (exporters set 30 s in `crates/semaffore/src/wire/exporters.rs:106`), `io_timeout_of` ignores `lookupTimeout` and hardcodes `1s`; `Dial::step` can spend 5× `connect_timeout` on a silent endpoint and `is_cluster` probes seeds sequentially; `Endpoint::to_static` writes `client` before `read_only` (`Relaxed`); `with_call_timeout` leaves `phases.wait` unclamped; `Remaker::make_node` passes `roots = None` to `Dial::of`.

### Core metadata handling

- **Denied `HMGET` clears `FormatUnsupported` (#579)**: `forget_denied` clears `table.unsupported` and calls `set_unsupported(name, false)` for every queried segment on `NOPERM`, whereas Go's `disableMeta` preserves `FormatUnsupported` for denied segments.

### Valkey usage exporter

- **Missing `MULTI` probe and refusal handling (#580)**: Without `MULTI`/`DISCARD` probing before export, a user lacking `+multi` causes Valkey to reject `MULTI`, execute the following counter commands immediately outside a transaction, and reject `EXEC`. GLIDE returns only the `MULTI` error, and Rust counts the applied writes as dropped/lost.
- **Marker key-pattern ACL fallback (#581)**: Key-pattern `NOPERM` replies omit `'set' command`, so `named_command` returns `None` and Rust never disables markers or resends unmarked.
- **Cluster isolation and internal retries (#582, #583)**: `write.rs` routes exclusively through `Via::Cluster`, and GLIDE retries cluster `MULTI`/`EXEC` 3× (≥ 3.84 s) on `READONLY`/`TRYAGAIN`/`CLUSTERDOWN`/`MASTERDOWN`, converting immediate server replies into `WriteError::Lost` when `timeouts.io` or remaining flush budget is below ~4 s.
- **Flush abort, deadline cap, and `read_only` clearing (#584, #585, #586)**: With `onExhausted: keep` (the default) or when the flush runs out of time, `give_up` returns `Sent::Stop` on `UsageError::Unavailable` (`onExhausted: drop` with retries spent returns `GivenUp` and continues, `flush.rs:752-782`); `FlushSettings.timeout` is hardcoded to `30s` instead of `max(interval, 30s, retry.max_elapsed)`; `UsageError::PartlyRefused` skips clearing `read_only` and setting `delivered`.

## Go defects fixed in the port

1. **Hostless / `?` nodes in `CLUSTER SLOTS`**: Go (`modules/core/segment/valkeysegment/hold.go:150-156`) ignores `host`/`port` parse errors and collapses unknown entries into `":6379"` / `":0"`. Rust (`crates/semaffore-valkey/src/reply.rs:441-473`) drops ranges with empty or `?` hosts or invalid ports so their slots route via `Via::Cluster`.
2. **Multi-page `SSCAN` cursor cycles**: Rust tracks previously seen cursors in `Scan` (`crates/semaffore-valkey/src/reply.rs:40, 74, 120`) and returns `StoreError::CursorLoop` on any repeated cursor, not only an immediate self-loop.
3. **Late reconnect count race in breaker**: Rust's `reconnects_seen` only advances upward (`crates/semaffore-breaker/src/breaker.rs:192-193, 308-318`), preventing a late report of an older count from reviving an open breaker twice.
4. **Last-use timestamp after a forward clock step**: Rust bounds drained timestamps and resets per drain (`crates/semaffore-usage/src/flush.rs`, `crates/semaffore-core/src/usage.rs`), documented in [Differences from Semaphore](../userguide/reference/differences-from-semaphore.md#configuration--runtime-differences).

## Deliberate differences already documented

### Listed in `differences-from-semaphore.md`

Verified against `docs/userguide/reference/differences-from-semaphore.md`:

- **Late reconnect reports** (line 42).
- **Cluster reconnect mechanism** (line 43): probes with `SMISMEMBER ... semaffore:probe` / `EXISTS <beside>` after 1 failure (or `MOVED`/`ASK`/`CLUSTERDOWN`) and runs until answered, with exponential hold-off.
- **Valkey server certificate marked as `CA:TRUE`** (line 49): refused by rustls.
- **Last use of a flag after a clock step** (line 76).
- **Lookup segment missing negative-TTL skip** (line 82).

### Documented elsewhere (not listed on `differences-from-semaphore.md`)

- **Per-shard standalone clients & stall remake**: works around `glide-core` `0.3.0` lacking `response_timeout` on cluster slot refresh and holding calls on disconnected standalone sockets (`crates/semaffore-valkey/src/shards.rs`, `crates/semaffore-valkey/src/stall.rs`, `crates/semaffore-valkey/README.md`).
- **Fixed `RECONNECT_STRATEGY` backoff (50/100/200 ms)** (`crates/semaffore-valkey/src/lib.rs`).
- **`tls.serverName` refused** (`crates/semaffore-valkey/src/connect.rs`, `crates/semaffore-valkey/README.md`, `AGENTS.md`).

## Verified clean areas

- **`SecretFile` `{fromFile}` gate** (`crates/semaffore-valkey/src/connect.rs`): coalesces concurrent reads, releases callers on `Reading::Overdue`, clears `under_way` before `send_replace`, and guards against panics.
- **`LoadGate` and `Loading` RAII guard** (`crates/semaffore-valkey/src/recovery.rs`, `shards.rs`): always released on drop/cancellation/panic; `Notified::enable` runs before `claim_now`.
- **`Endpoint::rebuild` async lock** (`crates/semaffore-valkey/src/lib.rs`): password file read happens before locking `rebuild`.
- **`Shard::start_dial` and `Down` RAII guard** (`crates/semaffore-valkey/src/shards.rs`): always clears `down = false` on task exit, abort, or panic.
- **`slots::slot_of`** (`crates/semaffore-valkey/src/slots.rs`): matches CRC16-XMODEM and first non-empty `{...}` hash tag rules.
- **Usage key layout, escaping, UTC bucket boundaries, command order, `lost_uses` deduplication, retention JSON, and `MarkerState` locking** (`crates/semaffore-valkey/src/usage.rs` vs `exporter/kvusage` and `internal/usagekit/layout`).
- **Mid-`MULTI`/`EXEC` disconnect non-retry**: `glide-core-engine` `0.2.0` (`src/types.rs:1306-1312`) maps `ConnectionReset`/`BrokenPipe`/`UnexpectedEof` to `RetryMethod::Reconnect` (not `ReconnectAndRetry`), so GLIDE surfaces disconnects as `WriteError::Lost` rather than silently retrying transactions.
