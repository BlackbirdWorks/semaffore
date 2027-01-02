# Model checking

[loom](https://crates.io/crates/loom) runs a test again and again, once for each way its threads can interleave under
the C11 memory model, as far as loom models that memory model. Ordinary tests reach only the interleavings the
scheduler happens to produce.

A passing model is not a proof for every execution the memory model allows. The
[documentation of loom 0.7.3](https://docs.rs/loom/0.7.3/loom/#limitations-and-caveats) and its
[README](https://github.com/tokio-rs/loom/blob/v0.7.3/README.md) say:

- it cannot emulate every reordering that `Relaxed` allows, nor some reorderings across different atomic variables with
  other orderings, so there are faults it cannot catch;
- it does not explore load buffering;
- it treats `SeqCst` loads, stores and updates as `AcqRel`, which can report a fault that cannot happen
  (`fence(SeqCst)` is supported).

The modelled code uses `Relaxed` (the reconnects a breaker has seen, the failure streak of a recovery, the counts of
unanswered calls and of tries), `Acquire`,
`Release` and `AcqRel`, and no `SeqCst`; only the models' own counters use `SeqCst`.

## How to run it

```sh
task loom
```

This is `cargo test --release -p semaffore-breaker -p semaffore-claims --test loom` with `RUSTFLAGS="--cfg loom"` and a target directory of
its own. The flag is for the model build only, never for a build that ships. `task loom` and the CI job `loom` also run
Clippy on that build, with warnings denied. The job is not part of `ci-ok` until it has been stable for a week.

`LOOM_MAX_PREEMPTIONS` bounds a run; no bound is set, and the whole run takes seconds. `LOOM_LOG=trace` and
`LOOM_CHECKPOINT_FILE` help to follow a failing interleaving (see the loom documentation).

Loom 0.7.3 also reports an execution that C11 does not allow when a `swap` finds the value it writes already there and
another thread stores at the same time: a later read-modify-write still finds the swapped value. The modelled code
claims with `compare_exchange`, where a loser writes nothing.

## The switch

`crates/semaffore-breaker/src/sync.rs` is where the sync types of the breaker crate come from; `semaffore-claims` has
atomics alone and picks `std` or loom where it imports them. The shipped build re-exports the
`std`, `parking_lot` and `arc-swap` types. Under `cfg(loom)` the atomics are loom's, and `Mutex` and `ArcSwap` are
stand-ins built on a loom mutex, because the two crates do not run under loom. loom is a dependency under `cfg(loom)`
alone.

## What can be built for a model

The flag reaches every dependency, and tokio under `cfg(loom)` has no `net` and no `fs`. So a crate builds for a model
only when nothing below it needs those: today `semaffore-breaker` and `semaffore-claims` alone. `semaffore-core` uses `tokio::fs`, so neither
it nor a crate on top of it builds (`usage`, `loader`, `segments`, `stream`, `file`, `valkey`); `semaffore-s3` (AWS SDK)
and `semaffore-otel` (hyper) do not build either. A decision of such a crate is modelled by giving it to
`semaffore-breaker` as a plain type with no I/O, as was done for the two of the Valkey store, or, where it is no
matter of a breaker or a store connection, to `semaffore-claims`, as was done for the usage counter of the core.

## What is checked

Every model is in `tests/loom/` of `semaffore-breaker` or `semaffore-claims`, goes through the public API of the crate, and is explored
with no preemption bound, with two or three threads.

Store recovery (`recovery.rs`):

- a failure noted while other lookups are served stays noted;
- what another thread sees of a noted node or a counted reconnect is whole;
- a count ages out under served lookups, and the state is healthy again;
- after any mix of a call, its reconnect, a dropped reconnect and served lookups, one more served lookup of the node
  clears the state and the next reconnect can be claimed;
- one reconnect runs at a time, and one asked for while the running one ends is not lost.

"Healthy again" holds for counts. A node that is still to be asked about is cleared by a served lookup of that node or
by a reconnect, not by age.

Breaker (`breaker.rs`):

- reports that come together open it once, and late reports of an older generation change nothing;
- one of the callers that meet the end of a cool-down gets the probe, and never two probes are out;
- after any mix of probes and a reconnect, a later probe that succeeds closes it;
- a reconnect buys one early probe, also when a caller tells an older count late.

The retries of a refused transaction (`recheck.rs`):

- of two claimants of a due try one wins, and the try is counted once;
- a try that ends with no answer does not block the next one;
- after a failed try none is claimed before the next is due;
- a transaction that is being turned off is not tried before the first wait;
- a refusal beside the try that restored the transaction still arms the next try.

The new client for unanswered calls (`stall.rs`):

- of two calls that ask for a new client one gets the claim, and one that ends does not block the next;
- a call long after the counted ones does not count with them.

The usage counter of a flag (`semaffore-claims`, `usage.rs`):

- a use counted beside two takes is taken once, and the take that has it has its time;
- of the uses of two requests none is lost;
- when the slower of two requests has the earlier time, the later time is still in a take that reports uses, also after
  a take that found none.

The models above take at most two takes while two requests count, as one drain at a time does.

## What is not checked

- The stand-ins: `parking_lot` and `arc-swap` themselves are taken at their word.
- The futures of a reconnect: the models answer every probe at once, so no model covers a probe that is slow, silent or
  timed out, or a future that is dropped while it waits.
- Anything built on tokio primitives, `moka` or `DashMap`: loom does not model them.
- The request path as a whole.

## Own concurrency logic in the workspace

Found with:

```sh
git grep -n -E 'Atomic(U|I|Bool|Usize|Ptr)[0-9a-z]*|Mutex|RwLock|OnceLock|Notify|Semaphore|compare_exchange|fetch_(add|sub|update|max)' -- 'crates/*/src/*'
```

`ArcSwap`, `DashMap`, `watch` and `moka` were searched too. `semaffore-testhelpers` (test doubles) is left out.

Read for this part and left: `segments/flight.rs` keeps the whole claim in `DashMap` and `watch` (a lead that is
dropped takes its entry out and closes the channel, so a waiter is answered; what it promises is covered by
`core/tests/segments/coalescing.rs` and `inflight.rs`, at the interleavings those reach); `SharedQueries` of `eval` does its
look-up-or-insert and its sweep each under one `std` mutex, and what is left is the race of `Weak::upgrade` with the
last drop, which loom does not model; `AnswerSlot` and the values of a `FlagSetState` are `OnceLock`, which loom has
not; the flush of `usage` is one task for each exporter, and its drain and hand-out to the queues are under one lock.

"yes": `std` or `parking_lot` atomics and locks alone, loom can model it. "partly": the atomics and locks can be
modelled once what is beside them is stood in or split off. "no": the logic is the tokio, `moka` or `DashMap` type.
loom has no `OnceLock`; one needs a stand-in.

Checked here:

| Module | What it protects | loom |
| --- | --- | --- |
| `breaker/src/breaker.rs` | breaker state and generation, reconnects seen | yes, `ArcSwap` stood in |
| `breaker/src/recovery.rs` | reconnect claim, noted nodes, failure streak | yes, `Mutex` stood in |
| `breaker/src/recheck.rs` | claim of the one try of a refused transaction, its try count (was `valkey/src/transaction.rs`) | yes, atomics alone |
| `breaker/src/stall.rs` | unanswered calls, claim of the one new client (was in `valkey/src/stall.rs`) | yes, atomics alone |
| `claims/src/usage.rs` | uses and last use of a flag between two takes (was in `core/src/usage.rs`) | yes, atomics alone |

Left. "yes" here speaks of the primitives; none of these crates builds for a model (see above), so each needs its
decision moved first:

| Module | What it protects | loom |
| --- | --- | --- |
| `core/src/segments/flight.rs` | one store call for concurrent askers of a key | no (`DashMap`, `watch`) |
| `core/src/segments/lru.rs` | cached segment answers | no (`moka`) |
| `core/src/segments/gate.rs` | cap of calls out, its refusal log | partly (tokio `Semaphore`) |
| `core/src/segments/mod.rs`, `set.rs`, `request.rs`, `request/answers.rs`, `call.rs` | held sets, members, per-segment flags | partly (`ArcSwap`, tokio) |
| `core/src/segments/meta.rs`, `meta/reads.rs`, `meta/held_sets.rs` | connection state, metadata, epochs, counters | partly (tokio `Mutex`, `Notify`) |
| `core/src/segments/snapshots.rs` | epoch and held set of a lookup segment whose version changed | partly (`ArcSwap`, `moka`) |
| `core/src/changes.rs` | change feed queues, content sum | partly (`Notify`, `OnceLock`) |
| `core/src/inprocess.rs` | forms made once and shared | no (`ArcSwap`, `watch`, `OnceLock`) |
| `core/src/rulefail.rs` | log budget and counters of failed rules | yes |
| `core/src/ratelimit.rs` | refused count of the request limit | yes |
| `core/src/events.rs` | ingestion counters | yes |
| `core/src/usage.rs` | the fold of whole-set answers into the flags, under the ledger's lock (its counter is `claims`) | yes |
| `core/src/trace.rs` | open flag source passes | yes |
| `core/src/calls.rs`, `pretag.rs`, `scheduled.rs`, `state/flag_set.rs` | values set once | partly (`OnceLock`) |
| `core/src/cache.rs` | reload notices | no (`watch`) |
| `core/src/state/loading.rs`, `status.rs` | load and readiness marks | yes |
| `core/src/state/registry.rs` | the published snapshot | no (`ArcSwap`, `watch`) |
| `core/src/poll/check.rs` | retries and counts of a start-up check | yes |
| `usage/src/ledger.rs` | usage registrations | yes |
| `usage/src/flush.rs`, `flush/drive.rs` | a count flushed once | yes |
| `loader/src/refresh.rs` | config-sync rounds | no (`DashMap`, `watch`, `Notify`) |
| `loader/src/loader/slow.rs` | a slow read given up once | partly (`Notify`, `Semaphore`) |
| `loader/src/lanes.rs`, `lanes/answers.rs` | answers of the source lanes | partly (`Notify`) |
| `loader/src/loader.rs`, `loader/content.rs`, `check.rs`, `passes.rs` | shared parses, told-once sets, abandon mark | yes |
| `loader/src/loader/setup.rs`, `supervisor.rs`, `supervisor/run.rs` | wake-ups, stop, definitions | no (tokio) |
| `segments/src/watch.rs`, `holder.rs` | watcher progress and stop: one counter, no claim to model | partly (tokio token) |
| `stream/src/hub.rs`, `limiter.rs` | stream groups, shares and drain | no (`DashMap`, `watch`, `Notify`) |
| `eval/src/engine.rs`, `written.rs` | values made once | partly (`OnceLock`) |
| `http/src/collect.rs`, `collect/budget.rs` | body byte budgets | no (tokio `Semaphore`) |
| `http/src/listen.rs`, `listen/limits.rs`, `listen/handshake.rs` | connection counts and drain | partly (tokio) |
| `http/src/server/settings.rs`, `traced.rs` | warn-once marks, byte counts | yes |
| `http/src/ws.rs`, `sse.rs` | socket groups and publications | no (`DashMap`, tokio channels) |
| `http/src/tls.rs` | certificates swapped whole | no (`ArcSwap`) |
| `s3/src/connection.rs`, `lib.rs` | held requests, partial reads, counters: each one lock or one counter, no claim | yes |
| `otel/src/export_state.rs` | exporter health: one lock around the whole note | yes |
| `valkey/src/usage.rs`, `lookup.rs`, `lookup/send.rs`, `probe.rs` | write attempts and marker state (one lock each), tell-once marks, counters | yes |
| `valkey/src/shards.rs`, `recovery.rs` | slot table swapped whole, one read of the slots at a time, down mark of a node | no (`ArcSwap` of live clients, `watch`, `Notify`) |
| `valkey/src/lib.rs`, `stall.rs`, `connect.rs`, `connector.rs` | task handles, client swap, node gone mark, one dial at a time | no (tokio tasks, `ArcSwap`, `watch`) |
| `semaffore/src/app.rs`, `app/*.rs`, `reload.rs`, `signals.rs`, `logs.rs` | shutdown and reload wiring | no (tokio) |
