# Operations

What a running relay tells, and what bounds it. The settings are in the [configuration reference](configuration.md).

## Logs

The relay writes its log on standard error. `observability.logging.level` is `debug`, `info` (default), `warn` or
`error`. `observability.logging.format` is `json` (default) or `text`. The variables `SEMAPHORE_LOG_LEVEL` and
`SEMAPHORE_LOG_FORMAT` take the same values and win over the file; another value refuses the start with a line that
names the variable. The level is that of the relay's own lines: libraries stay at `warn` or `error`. `RUST_LOG` is not
read.

The lines are those of the stock formatters of `tracing-subscriber`, written by the stock non-blocking writer of
`tracing-appender`: a thread that logs puts its line in a queue of 16,384 lines and a thread of its own writes it, so no
request waits for the reader of standard error. **Lines can be dropped.** When the reader stalls or is too slow and the
queue is full, a new line is dropped; `config.droppedLogLines` of `/info` and the counter `semaffore.log.lines.dropped`
count them. A stop writes what is queued and waits about a second at most for the reader. Lines that are still queued
are lost when the reader stalls at the stop, and when the process is killed or aborts. semaphore does not drop: its
writes wait for the reader.

- `json` writes one object a line: `timestamp` (UTC, RFC 3339), `level`, the fields of the line with `message`,
  `target`, and, inside a traced request, a usage flush or a flag source pass or check, `span` with `trace_id` and `span_id`.
- `text` writes the time, the level, the span with its IDs, the target, the message, then `key=value` fields.
- A list (the flag sets of a segment name defined twice) is a string that holds a JSON array: a log field holds no list.

| This relay | semaphore |
|---|---|
| `timestamp`, RFC 3339 | `ts`, seconds since the epoch |
| `message` | `msg` |
| `target`, the module | `caller`, file and line |
| `level` in upper case | lower case |
| `span.trace_id`, `span.span_id` (also `span.name`) | `trace_id`, `span_id` |
| a list is a string of a JSON array | an array |
| `text`: the text format of the library | logfmt |

- A lookup id over `segments.resolver.maxIdBytes` is warned of at most once a minute for each segment, and a segment
  that is missing in the store with `missingKey: unknown` once when it is found missing and once when it is back
  (lookup mode). The lines name the segment, never an id.

Each change of what is served writes one `info` line, `runtime reload`, with semaphore's names: `outcome`, `code`,
`generation`, `snapshot`, `flagsets.created`, `.updated`, `.deleted`, the same three of `flags`, `objects.ok`, `.stale`,
`.missing`, `.pending`, `.invalid`, `rejected` and `duration` (a text such as `12ms`). `snapshot` is the generation, as in `/info`. The `objects` counts are of files: `.stale` cannot be read again and
`.invalid` was refused (in both cases the last good content, if any, is served), `.missing` was never read, `.ok` are
the others that are served; `.pending` is always 0 here. A pass that changes nothing writes no such line.

With in-process evaluation on, a change is followed by semaphore's `warn` line when flags of the flag sets that changed
are served disabled to in-process providers: `flags_in_reloaded_flag_sets` (their number) and `metadata`.

A panic is logged with its message (field `panic`), as semaphore logs it. Before that line is written, every secret
value the relay is configured with is replaced by `[redacted]` (only the lines of panics are searched; before the log
is set up, a panic is told by its location alone, without its message): store passwords (again each time a password
file is read again), AWS keys and tokens given to it, read by it from the environment or issued to its web identity,
the TLS private key (from the environment or from `keyFile`, again when the file is replaced; whole and line by line),
OTLP exporter headers, the passwords in proxy and OTLP endpoint URLs of the environment, admin keys and the API keys of
the flag sets (from the moment a set is served). A value is found as written, escaped, percent-encoded or in base64.
Not covered: a value shorter than 6 bytes (it would take ordinary words out of the message), part of a value, another
encoding (such as the binary form of a key), credentials the AWS SDK obtains by itself (profile files, instance or
container roles, an assumed role), and secrets the relay was never configured with, such as a value a caller sends in a
header or in the evaluation context. Configured credentials, renewed ones (issued tokens, key files) and API keys are
held apart, at most 10,000 of each, the ones registered longest ago dropped first.

### Access log

One line for each request, on both listeners. The fields are `method`, `route` (the route template, never the path;
`/` for a request that no route serves), `status`, `latency`, `size` (the response body, 0 when its length is not known
in advance) and, for a failed request, `error` (the status text, or `panic recovered`). No key, flag key, id, query,
header value or client address is in it. A refused key (401) has no `error`, as in semaphore. The messages are `Success`, `Redirection`, `Client error` and `Server error`.

| Answer | Level |
|---|---|
| 5xx | `error` |
| 4xx, also an unknown flag | `warn` |
| 401, a 404 of a path with no route, a client that went away (499), anything below 400 | `debug` |

`/health`, `/livez`, `/readyz`, `/startupz`, `/info` and `/metrics` are logged only with the `debug` level on; with it
on they have the level of their status, as in semaphore.

## Metrics

With OpenTelemetry metrics on, these go out with the process and runtime metrics. They are read from counters when
the metrics are exported; requests only add to counters. Attributes hold names of the configuration only.

| Name | Kind | Unit | Attributes | Meaning |
|---|---|---|---|---|
| `semaffore.flagsource.passes` | counter | `{pass}` | `semaphore.flagsource.source`, `semaphore.flagsource.result` (`ok`, `failed`) | Passes over each flag source, by whether they read everything of it |
| `semaffore.flagsource.last_pass.age` | gauge | `s` | `semaphore.flagsource.source` | Time since the last pass of the source that read all of it; absent before the first |
| `semaffore.flagsets.served` | gauge | `{flagset}` | | Flag sets that are served |
| `semaffore.flagsets.refused` | gauge | `{file}` | | Flag set files that are not usable |
| `semaffore.reloads.rejected` | counter | `{reload}` | | Rejected reloads of the bootstrap file |
| `semaffore.rules.failures` | counter | `{failure}` | `semaphore.flagset.name`, `semaphore.flag.name` | Failed rule evaluations; the first 100 flags that failed since the start have a series each (a flag that a reload removes keeps its own until a restart), the others share `otel.metric.overflow=true`; no series before the first failure |
| `semaffore.usage.queued` | gauge | `{record}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Usage records not written yet; only with a usage exporter |
| `semaffore.usage.lost` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses refused for good, or sent and never confirmed; only with a usage exporter |
| `semaffore.usage.dropped` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses given up for any reason (the bound of the owed records, or retries over with `onExhausted: drop`); those of `semaffore.usage.lost` included; only with a usage exporter |
| `semaffore.usage.flush_failures` | counter | `{flush}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Failed writes of the usage exporter; only with a usage exporter |
| `semaffore.segment.lookups` | counter | `{lookup}` | `semaphore.segment.connection` | Ids looked up in lookup segments; for each connection that a segment of a served flag set uses |
| `semaffore.segment.cache_hits` | counter | `{lookup}` | `semaphore.segment.connection` | Those answered from the memory of the relay; for each connection that a segment of a served flag set uses |
| `semaffore.segment.store_errors` | counter | `{error}` | `semaphore.segment.connection` | Failed lookup calls and snapshot pulls; not the failed background reads of held sets; for each connection that a segment of a served flag set uses |
| `semaffore.log.lines.dropped` | counter | `{line}` | | Log lines dropped because the queue of the log writer was full |
| `semaffore.segment.unsupported_format` | gauge | `{segment}` | `semaphore.segment.connection` | Segments whose metadata `format` the relay does not support (semaphore `semaphore_segment_unsupported_format`); for each connection that a segment of a served flag set uses |
| `semaffore.segment.concurrency.refused` | counter | `{lookup}` | `semaphore.segment.connection` | Lookups refused by `segments.resolver.default.concurrency`; not counted in `semaffore.segment.unknown`; a series appears with its first refusal |
| `semaffore.segment.breakers` | gauge | `{segment}` | `semaphore.segment.connection`, `semaphore.segment.breaker.state` (`closed`, `open`, `half_open`) | Lookup segments by the state of their circuit breaker; for each connection that a segment of a served flag set uses |
| `semaffore.segment.breaker.transitions` | counter | `{transition}` | `semaphore.segment.connection`, `semaphore.segment.breaker.state` (`closed`, `open`, `half_open`) | Changes of state of the circuit breakers, by the state entered; a series appears with its first change |
| `semaffore.segment.unknown` | counter | `{lookup}` | `semaphore.segment.connection`, `semaphore.segment.reason` (`store`, `circuit_open`, `timeout`, `unsupported_format`, `unanswered`) | Lookups left unknown by a failed lookup; not counted: a missing set under `missingKey: unknown`, and snapshot segments; a series appears with its first such lookup |
| `semaffore.segment.lookup.duration` | histogram | `s` | `semaphore.segment.connection`, `semaphore.segment.lookup.outcome` (`ok`, `error`, `timeout`) | Store calls of segment lookups; a series appears with its first store call |
| `semaffore.segment.refused_while_dialing` | counter | `{lookup}` | | Lookups refused at once while the store connection was being dialled; only with a `valkey` connection |

A segment that several flag sets hold is counted once. The three counters are kept by the connection, so a reload does
not reset them; a lookup adds one to them as it is answered, and nothing else is done for the metrics on a request.

The calls to the stores are timed under the names of semaphore's client libraries, also with traces off:

| Name | Kind | Unit | Attributes | Meaning |
|---|---|---|---|---|
| `http.client.request.duration` | histogram | `s` | `http.request.method`, `url.scheme`, `server.address`, `server.port` (when the endpoint writes one), `http.response.status_code` (when there is an answer) | Each HTTP exchange with S3; only with an `s3` connection |
| `valkey_command_duration_seconds` | histogram | `s` | | Each command or pipeline of the Valkey segment store and the usage exporter; only with a `valkey` connection |
| `valkey_command_errors` | counter | | | Those that ended with an error; the series appears with the first error |

Requests, change streams, the data collector and the process:

| Name | Kind | Unit | Attributes | Meaning |
|---|---|---|---|---|
| `http.server.request.duration` | histogram | `s` | `http.request.method`, `url.scheme`, `network.protocol.name`, `network.protocol.version`, `http.route`, `http.response.status_code` | Each traced request on the main port: only when traces are on too; not the health paths or `observability.tracing.skipPaths` |
| `semaffore.collector.events` | counter | `{event}` | `outcome` (`received`, `ingested`, `invalid`, `not_public`, `oversized`) | Events sent to the data collector; only with in-process evaluation on |
| `semaphore.streams.open` | gauge | `{stream}` | `transport` (`sse`, `websocket`) | Open change streams; only with a change stream on; both transports have a series |
| `semaphore.streams.max` | gauge | `{stream}` | | The cap on open streams, 0 for none; only with a change stream on |
| `semaphore.streams.refused` | counter | `{stream}` | `transport`, `reason` (`cap`, `key_cap`, `anonymous_cap`, `draining`) | Streams refused with 503; only with a change stream on; both transports have their series |
| `semaphore.streams.registered` | gauge | `{stream}` | `transport` | Streams that a change published now reaches; only for a change stream that is on |
| `semaphore.streams.stale_events` | counter | `{event}` | `transport` | Events not written to a client that had a newer state; only for a change stream that is on |
| `semaphore.streams.start_write_errors` | counter | `{stream}` | | SSE streams that ended before their first frame; only with the SSE stream on |
| `semaphore.streams.websocket.writes` | counter | `{message}` | | Messages that WebSocket clients took; only with the WebSocket stream on |
| `semaphore.streams.websocket.flagsets` | gauge | `{flagset}` | | Flag sets that have WebSocket clients; only with the WebSocket stream on |
| `semaphore.streams.websocket.closed` | counter | `{client}` | `reason` (`queue_full`, `write_timeout`, `write_error`) | WebSocket clients the relay closed; only with the WebSocket stream on |
| `process.memory.usage` | up-down counter | `By` | | Resident memory |
| `process.memory.virtual` | up-down counter | `By` | | Virtual memory |
| `process.cpu.time` | counter | `s` | `process.cpu.state` (`user`, `system`) | CPU time |
| `process.thread.count` | up-down counter | `{thread}` | | Threads |
| `tokio.runtime.workers` | gauge | `{thread}` | | Worker threads |
| `tokio.runtime.alive_tasks` | gauge | `{task}` | | Tasks that have not finished |
| `tokio.runtime.global_queue_depth` | gauge | `{task}` | | Tasks in the global queue |

There is no Prometheus endpoint.

## Readiness

Beside the flag sources, `/readyz` waits at the start for two things, each at most until `startTimeout`:

- the first dial of each segment store in use (`segments.waitForStores`, on by default);
- with [in-process evaluation](in-process-evaluation.md) on, the first load of the snapshot segments written into rules.

## Rotating a Valkey password

A connection whose `password` is `{fromFile: PATH}` reads the file again for every client it makes, so a password is
rotated with no restart and no `SIGHUP`. A password from `fromEnv` or `fromEnvB64` is read at the start only.

In this order, with a server ACL user:

1. Add the new password to the user, beside the old one (`ACL SETUSER <user> ><new>`).
2. Write the new password to the file.
3. Remove the old password (`ACL SETUSER <user> <<old>`).

Connections that are open stay logged in. When one is lost, its redial with the old password is refused, and the relay
makes a new client with the password of the file once calls go unanswered or fail. Until then lookups follow `onError`.
If the server is changed before the file, the same holds until the file has the new value, and the connection check
says `auth`. A file that holds nothing or only white space is refused at the start; later it makes no client, and a
warning names the setting.

## Valkey permissions

What the relay sends, for an ACL user. "Refused" means the user may not run the command.

### Segments

| Command | Sent for | When refused |
|---|---|---|
| `SMISMEMBER` | Lookups of the `set` layout. The start check sends it for a set read as a snapshot too. | Required. The start check reports it; lookups follow `onError`. |
| `EXISTS` | Lookups of the `keys` layout, and of a set with `missingKey: unknown`. | Required for those, as above. |
| `SSCAN` | Reading a snapshot, and a lookup set held in memory (`lru.hold`, on by default). | Required for snapshots: the start check reports it, and the last set is kept. For a held set, as `SCARD`. |
| `SCARD` | The size of a lookup set, before it is held in memory. A snapshot does not send it. | Optional. The start check warns once per connection, the check still passes, and no set is held: lookups go to Valkey. The relay tries again each time the set is due to be read, so `ACL LOG` keeps counting; set `lru.hold: false` to stop that. |
| `GET` | The version key of a segment that declares one. | Required for those: the start check reports it. |
| `HMGET` | The metadata hash (`:meta`), [what the segment writer records](segments.md#what-the-segment-writer-records). | Optional. The relay stops following the metadata, with one warning (tests `a_user_without_hmget_turns_the_following_off`, `the_start_check_turns_the_metadata_off_when_hmget_is_denied`). |
| `MULTI`, `EXEC` | A lookup that runs as one transaction ([`atomic`](configuration.md#valkey)). | Optional while `atomic` is unset: lookups go on without a transaction, with one warning, and it is tried again after 1 minute, then less often, up to every 15 minutes (tests `a_refused_transaction_falls_back_to_one_plain_call_and_is_tried_again`, `a_user_without_exec_only_falls_back_to_the_plain_call`). With `atomic: true`, an error. |
| `CLIENT ID`, `INFO` (`server`), and `MULTI`/`EXEC` around the latter | Checking that every page of a snapshot scan comes from the same server. | Optional. The scan goes on without that part of the check, and the command is not asked again; one `info` line says so (test `a_refused_probe_command_is_no_failed_call`). |
| `PING` | The start check, and before a silent client is replaced. | Optional: a refusal counts as an answer (test `a_connection_with_startup_starts_with_a_refused_command_and_the_flag_set_check_logs_it_once`). |

### Usage counts

| Command | Sent for | When refused |
|---|---|---|
| `MULTI`, `EXEC` | Each write is one transaction. | Required: without them a write fails. |
| `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE` | The hourly and daily counts and the last uses. | Required: a refused write is not sent again, and its counts are lost. |
| `PERSIST` | In place of the last two above for the last uses, when `lastUsedRetention` is `0s`. | Required then, as above. |
| `SET` | The delivery marker of each write, and the note of the retentions. | Optional. Counts are written without markers, so one can be counted twice after a lost answer; no note is written. Each is warned of once (test `a_user_without_set_has_its_counts_written_without_markers_told_once`). |
| `GET` | Reading the marker after a lost answer. | Optional: the write is sent again, so it can be counted twice; one warning. |

The relay does not read the counts back.

### The connection

| Command | Sent for | When refused |
|---|---|---|
| `INFO` | The client library looks for the primary when it connects. | The relay still connects (test `a_user_without_info_is_connected_as_semaphore_does`). |
| `CLUSTER SLOTS` | Finding a cluster and the owner of each key. | Required on a cluster. A single address that refuses it is taken as no cluster. |
| `ASKING` | A cluster that is moving a slot. | Required on a cluster. |
| `SELECT` | A `db` other than 0. | Required then. |
| `CLIENT SETINFO`, `CLIENT SETNAME` | The client library names itself. | Optional: nothing changes. |

`HELLO` and `AUTH` log the user in; the server lets every user run them.

### Examples

One user for segments and one for usage counts, with the default key prefixes. Add `~<key>` for each version key and
for each segment `key` or `keyPrefix` outside the prefix. Add `+select` with a `db`.

```text
ACL SETUSER segments on ><password> resetkeys ~semaphore:segment:* resetchannels -@all +ping +info +client|setinfo +client|setname +client|id +cluster|slots +asking +smismember +exists +sscan +scard +hmget +get +multi +exec
ACL SETUSER usage on ><password> resetkeys ~semaphore:usage:* resetchannels -@all +ping +info +client|setinfo +client|setname +cluster|slots +asking +multi +exec +hincrby +expireat +zadd +zremrangebyscore +persist +set +get
```

## /info

`GET /info` on the ops listener answers JSON. A field with nothing to report may be left out.

| Field | Holds |
|---|---|
| `cacheRefresh`, `flagsets` | When a flag set last changed; the same for each flag set by name. |
| `modes` | What is on: in-process evaluation and each change stream. |
| `publications` | `snapshots`, `setsRebuilt`: a pass with nothing changed adds to neither. |
| `openTelemetry` | The telemetry settings in use; of an endpoint only host and port. |
| `listeners` | The certificates the listeners serve. |
| `connections` | `name`, `open`, `max` of each listener with a connection limit. |
| `streams` | Counts of open, refused and closed change streams. |
| `rules` | `failures`, `overBudget`, `mostSteps`, `mostNodes`: see [rule limits](rule-limits.md). Left out while every rule is cheap. |
| `config.flagSources` | The last pass and error, `passes`, `failures`, the `objects` read, `invalid` files and `invalidCount`, `incompleteSources`, `waitingFor`, `slowReads`, `contentChecksum`, `lastErrorAt`, `startTimedOut`, `restoredUnconfirmed`, `startClaimMoves`, `generation`, `passesSeen`, the counts `flagSets` and `flags`, and, for each configured place, `sources`. |
| `config.flagSets` | For each flag set: `name`, `file`, `state`, `problems`, `flags`, `apiKeys` (a count), `rejected` and `segments` (`static`, `dynamic`, `unresolved`, `unresolvedNames`, `conflicts`, `conflictCount`, `dynamicStates`). |
| `config.objects` | For each flag set file, flag file and segments file: `name`, `kind`, `state`, `checksumHeld`, `checksumListed`, `flags`, `rejected`, `kept`. |
| `config.segmentStores` | `name`, `kind`, `state` of each segment store, and `refusedWhileDialing`. |
| `config.segmentBindings` | `snapshots` per connection, `live`, `heldMembers` and the cache `entries` of each lookup segment. |
| `config.exporters` | `name`, `kind`, `state`, `lastError`, `lastErrorAt`, `flushFailures`, `queued`, `usageLost`, `usageDropped`, `readOnly`. |
| `config.requestLimits` | `connection`, `maxPerSecond`, `refused`. |
| `config.reloads`, `lastReload`, `lastApplied`, `lastRejected`, `pendingRestart` | Reloads of the bootstrap file, and the settings that wait for a restart. |
| `config.staleness` | `lastConfirmed`, `lastSuccessfulReload`, `ageSeconds`. |
| `config.unknownFields`, `withdrawn`, `public`, `disabledAdminKeys` | Unknown fields of the files (`kind`, `fields`, `count`), flag sets withdrawn (`name`, `generation`; the 256 that left last, and a name that is served again leaves the list), the public flag sets (`sets`, `flags`, `present`), the number of admin keys that are disabled. |
| `config.state` | The `cacheDir` copy: `enabled`, `saves`, `saveErrors`, `lastSaveError`, `keptFlags`. |
| `config.generation`, `config.snapshot` | Counters of what is served. |
| `config.droppedLogLines` | Log lines dropped by a full queue. |

## OpenTelemetry variables

These are all the `OTEL_*` variables that the relay or an OpenTelemetry library in it reads.

The relay applies these. Where the bootstrap file sets the same thing, the file wins.

- `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_PROPAGATORS` (`tracecontext`, `baggage`,
  `b3`, `b3multi`, `none`).
- `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` (`otlp`, `none`).
- `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`: a ratio that is not a number from 0 to 1 gives 1.
- `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_EXPORTER_OTLP_HEADERS`, and the `_TRACES_` and
  `_METRICS_` form of each.
- `OTEL_EXPORTER_OTLP_CERTIFICATE`.

An OpenTelemetry library applies these by itself:

- `OTEL_BSP_SCHEDULE_DELAY`, `OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` (the batches of spans).
- `OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT`, `OTEL_SPAN_EVENT_COUNT_LIMIT`, `OTEL_SPAN_LINK_COUNT_LIMIT`.
- `OTEL_METRIC_EXPORT_INTERVAL`.
- `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` (`cumulative`, `delta`, `lowmemory`; anything else gives
  `cumulative`, without a warning).

These are read by a library and have no effect: `OTEL_BSP_EXPORT_TIMEOUT` and `OTEL_BSP_MAX_CONCURRENT_EXPORTS`
(without a warning), and the protocol and compression variables below, which are warned about.

These are not supported and are warned about:

- `OTEL_EXPORTER_OTLP_PROTOCOL` and its `_TRACES_` and `_METRICS_` forms, with a value other than `http/protobuf`: the
  relay speaks `http/protobuf` only.
- `OTEL_EXPORTER_OTLP_COMPRESSION` and its `_TRACES_` and `_METRICS_` forms, with a value other than `none`.
- `OTEL_EXPORTER_OTLP_INSECURE` and its `_TRACES_` and `_METRICS_` forms, with a value other than `false`.
- `OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE`, `OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE`.
- `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE`, `OTEL_EXPORTER_OTLP_CLIENT_KEY`, and the `_TRACES_` and `_METRICS_` form of
  each.
- `OTEL_METRICS_PRODUCERS`, with a value other than `none`.

A variable or value that is not supported is named in one warning at the start: those above, another exporter kind (the
relay still sends OTLP over `http/protobuf`), an unknown sampler or propagator, a bad sampler ratio. Telemetry never stops
the relay: when an exporter cannot be built (for example a CA file that cannot be read), one error line says so and the
relay serves without it.
The start line, `/info` and the warnings never write a setting that can be anything: of a protocol, an exporter kind or a
sampler only a known word is written, of a sampler argument only a number, and `not a known value` in place of the rest.
The service name is written as it is, and of an endpoint the host and port only.

## Connection limit

`maxConnections` of a listener is the most connections it holds open at once. It is off by default (unset or `0`).

```yaml
server:
  listeners:
    - name: api
      address: ":1031"
      maxConnections: 5000
```

- At the limit a new connection waits in the queue of the kernel and is served once another closes. It is not refused.
- At the limit of a TLS listener, a handshake that is 3 seconds old is closed (the oldest first, one at a time), so
  silent clients do not hold the places for the whole handshake timeout.
- An idle kept-alive connection and a TLS handshake in progress count too. A proxy in front holds many connections by
  design: set the limit well above what it keeps, or its requests wait.
- The probes on the same listener wait too. Put them on an ops listener without a limit; the relay warns at the start
  when the only listener has a limit.
- `GET /info` of the ops listener shows `connections` (`name`, `open`, `max`) for each listener that has a limit.
- semaphore has no such key, and neither has an older version of this relay: both refuse a file that uses it. Remove the
  key before you go back.

## Data collector

With `server.inProcessEvaluation: true`, `POST /v1/data/collector` takes the evaluations and tracking events that
GO Feature Flag providers send, with the
limits of `server.collector` (`maxBodySize`, 16MiB; `maxEvents`, 20000). This relay has no exporter of such events, so
they are checked and dropped, and the answer is `{"ingestedContentCount":0}`, as from semaphore with a usage exporter
only. Evaluations that a provider makes in its own process are not part of the usage counts: those hold what the relay
evaluated. With OpenTelemetry metrics on, `semaffore.collector.events` counts the events by `outcome`.
One request: a body of at most `maxBodySize`, read into a buffer whose capacity is never more than that. One flag set:
its read buffers take at most `maxBodySize`, until their bodies are decoded. All in flight: the read buffers take at
most four times `maxBodySize`, and at most `maxBodySize` bytes of body are decoded at a time; a body that does not fit
is answered 503 `Service Unavailable`. What this and decoding hold stays under 45 times `maxBodySize` (720MiB at the
default; set a smaller `maxBodySize` where the memory is less), derived from the types, not measured; not counted are the old buffer while one is moved to a larger one and
what the HTTP layer holds. No exporter exists yet; the copies for one, and the events it is handed, will come on top.
`server.collector.maxInFlightSize` is read and validated as semaphore validates it, but not applied (the start log
names it as ignored): `maxBodySize` is what bounds the collector's memory here, so lower that one to use less. Where
semaphore answers 503 to a body that does not fit its `maxInFlightSize`, this relay makes it wait for its turn to be
decoded, and answers 503 only when the read buffers are full.

## Shutdown time

From the first stop signal the relay ends, at the latest, after

    server.shutdown.drainDelay + server.shutdown.timeout + the drain window of the usage exporters + 3 s + 5 s

The number of open change streams is in none of these: they end one by one inside `drainDelay`, which lasts as long with
many of them as with none, and a connection still open at the end of `timeout` is closed, upgraded ones included,
whatever its handler is doing. The 3 s are the stop of OpenTelemetry. The 5 s are the most the process then waits at
its exit for a blocking call that still runs, a reload of a flag file for one. A second signal ends the shutdown at
once; one that comes while OpenTelemetry is stopping cuts that stop, and the wait at exit still applies.

## Memory allocator

The relay binary uses [mimalloc](https://github.com/microsoft/mimalloc) as its global allocator (CPU and memory against
the system allocator are measured: see the pull request that added it). The start log names it (`memory allocator`, field `allocator`).
Its `secure` mode (guard pages, randomised and encoded free lists against heap exploits, at some cost in speed that was
not measured here) is off. A build under Miri or a sanitizer keeps the system allocator. The libraries choose none.

On Linux the allocator asks for transparent huge pages. With them off the relay held 17.5 to 32.6 MiB less resident
memory at rest (1 to 400 flag sets). They buy CPU on large configurations: with 1000 flag sets of 30 flags, a single
evaluation took 2.3 % more CPU and a bulk evaluation 3.7 % more with huge pages off (an 8-core Linux machine with
transparent huge pages in `madvise` mode). Where memory matters more, set `MIMALLOC_ALLOW_THP=0` in the environment of
the relay to turn them off.

## CPU of a single evaluation

A single evaluation takes about 0.8 to 2.1 µs more CPU than on v0.2.0, by kind of rule (a plain flag: 24.1 against
22.2 µs). A bulk of 20 flags and a refused key take no more than on v0.2.0. These are
measurements of plain release builds (no profile-guided optimisation) on an 8-core Linux machine, with OpenTelemetry
off. Where the difference comes from, as far as it could be traced to one change (the prices are from separate runs and
do not add up exactly):

| Feature | CPU per single evaluation | How to switch it off |
|---|---|---|
| Change streams: bookkeeping of the listener | +0.41 to +0.49 µs | no switch: measured with the streams off |
| Access log, and the metrics of the relay's state (one change) | +0.9 µs | no switch |
| Paths answered as semaphore answers them | +0.34 to +0.40 µs | no switch |
| The data collector route | +0.15 to +0.21 µs | off unless `server.inProcessEvaluation: true`; the saving of leaving it off was not measured |
| Smaller changes right after v0.2.0 (bounds and refusals as semaphore), none measurable alone | +0.4 to +0.8 µs together | no switch |

About the second row, with the default configuration: a line of the [access log](#access-log) is written for a 5xx
answer and for a 4xx other than a 401, a 404 of a path with no route and a client that went away (499), not for those
nor for a success or a monitoring path, and the metrics of the relay's state are recorded only with OpenTelemetry metrics on,
which they are not unless an endpoint or an exporter is set. The cost is paid all the same. `observability.logging.level:
error` showed no clear difference. With the streams off (the default) there are no stream routes and tasks;
this version reads a socket once for each request with streams on or off, and no CPU gain from leaving them off was
measured.

## Which build, and what it needs from the CPU

There is one build for each Linux platform of a release (`x86_64` and `aarch64`, archive and image), so there is nothing
to choose. It is compiled for the baseline of the platform: any x86-64 CPU (SSE2) and any 64-bit Arm CPU (NEON) is
enough. Some libraries use wider instructions when they find them at run time (the SHA-1 of a bulk `ETag` uses AVX2 on
x86-64, for one). There is no x86-64-v3 build: in a measurement on the request routes it showed no clear gain. An
aarch64 build for newer cores was not measured.
