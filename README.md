# semaffore

[![codecov](https://codecov.io/gh/BlackbirdWorks/semaffore/graph/badge.svg)](https://codecov.io/gh/BlackbirdWorks/semaffore)
[![CodeFactor](https://www.codefactor.io/repository/github/blackbirdworks/semaffore/badge)](https://www.codefactor.io/repository/github/blackbirdworks/semaffore)

A Rust re-implementation of one use case of the Go feature flag relay
[semaphore](../semaphore): read flag set files, flag files and segments files from S3 buckets, resolve segments from
YAML or Valkey, and answer OpenFeature clients over OFREP.

Status: phase 1. The YAML document model of the bootstrap file, flag set files, flag files and segments files is
ported and tested against semaphore's own documents, and the relay serves OFREP from them.

Parity baseline: semaphore v1.16.0. CI runs that release and this relay over the same stores and compares their
answers (`crates/semaffore/tests/differential.rs`, which also lists the accepted differences).

## Scope

- YAML configuration only; the same files that semaphore loads load unchanged, except that the stream settings are
  objects, `server.ofrepEventStream` is removed, and the change streams, the data collector and the flag change route
  are off by default: see [Known differences](#known-differences).
- Flag sources: S3. Segments: static, YAML, Valkey (lookup and snapshot).
- Client API: OFREP (single and bulk evaluation, API keys, flag sets, ETag, probes). The GO Feature Flag routes are
  behind the switches under Modes below.
- Change streams over SSE and WebSocket, both off by default (`server.streams.sse.enabled: true` and
  `server.streams.websocket.enabled: true` turn them on): see [change streams](docs/streams.md).
- With `server.inProcessEvaluation: true`, `POST /v1/data/collector` takes the evaluations and tracking events that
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
- The routes that in-process GO Feature Flag providers poll, `GET /v1/flag/change` and `POST /v1/flag/configuration`,
  are served with `server.inProcessEvaluation: true` (off by default: they answer 404). The members of a static segment and of a
  loaded snapshot segment are written into the rules of the flag, for a flag set with an API key and within the
  `maxInlined...` bounds; `/readyz` waits for the first load of those snapshot segments, at the latest until
  `startTimeout`. A flag whose segments cannot be written (a lookup segment, a public flag set, over a bound), or that
  holds an integer outside the 32-bit range, is served switched off with the reason in its metadata: evaluate it on the
  relay.
- GO Feature Flag providers: the Go, JavaScript server, Java and .NET ones that evaluate in process are tested in both
  modes, in process and over the relay (`provider_tests/`). Where an answer differs in process, the suite lists it:
  `go/inprocess_test.go` (`otherAnswers`), `js-provider/provider.test.js`, `ofrep-java-tests/` (`EvaluationModesTest`)
  and `dotnet-inprocess-tests/differences.txt`. The same differences show against semaphore. The .NET provider of
  `dotnet-integration-tests/` asks over OFREP only and is tested too. The JavaScript web provider does not work with this
  relay: it reads `/v1/allflags`, which this relay does not have (it was not run).
- Valkey usage export, OpenTelemetry metrics and tracing, counters in `/info` on the ops port, hot reload, config sync.
  There is no Prometheus endpoint.
- `/info` also has `publications` (`snapshots`, `setsRebuilt`), this relay's own: a pass with nothing changed adds to
  neither.
- While a Valkey segment connection is still being dialled, lookups refused at once are counted: `refusedWhileDialing`
  in `segmentStores` of `/info` (left out at zero) and, with OpenTelemetry metrics on,
  `semaffore.segment.refused_while_dialing`.
- `cacheDir`: a saved copy of the served flag data. It holds the API keys; keep it private.

### Modes

| Setting | Default | Routes of the main port |
|---|---|---|
| always | | OFREP (`POST /ofrep/v1/evaluate/flags` and `/{flagKey}`), `/health`, `/livez`, `/readyz`, `/startupz` |
| `server.inProcessEvaluation: true` | off | `POST /v1/data/collector`, `GET /v1/flag/change`, `POST /v1/flag/configuration` |
| `server.streams.sse.enabled: true` | off | `GET /stream/v1/sse/flag/change` (OFREP event stream) |
| `server.streams.websocket.enabled: true` | off | `GET /stream/v1/ws/flag/change` (GO Feature Flag change stream) |

A route that is off answers 404 as an unknown path does: no key is checked and no body is read. `/info` on the ops port
shows what is on under `modes`. A `server.collector` block given while in-process evaluation is off is not applied, and
so are the other settings of `server.streams` while neither stream is on: the start log says so.

## Segments

- One segment is held once. Every flag set that lists the same segments file (same connection, key and content) shares
  its held set, its cache of answers, its snapshot, its refresh reads and its store check, as in semaphore; a file with
  other content is another one. Flags, rules and definitions stay with their flag set. A public flag set that lists the
  same file as a flag set with API keys reuses the members already in memory. What no flag set keeps any more is released
  by the segment watcher (a request releases nothing), and the state goes when no flag set lists the file.
- A segment name belongs to a flag set. When the listed files define it twice, the first definition stands, in the order
  of the `segments` list, of the keys under a prefix and of each file; the later one is not loaded. It costs no store
  command and nothing of it is read from a store, unless another flag set that lists the file keeps it. The flag set
  keeps its state. One `warn` line tells each skipped definition, however many flag sets have it: `segment`, `kept`,
  `skipped`, `flagSetCount` and `flagSets` (the first 5 names). It is not written again while a flag set has the
  conflict. At most 20 new lines are written at a change, and one more gives the number of the others (`notListed`), as
  in semaphore. `semaffore check` warns of it in the same words.
- `/info`: `config.flagSets[].segments.conflicts` (`name`, `kept`, `skipped`, at most 20) and `conflictCount`, both left
  out without a conflict; `config.segmentBindings.heldMembers`, the members in lookup held sets and snapshots with a
  shared one counted once; members written in files are not counted (left out at zero).
  `config.segmentBindings.lookups` (`connection`, `name`, `entries`), the answers in the cache of each lookup segment,
  a shared cache told once; an expired answer counts until it is asked for again or evicted.

### What the segment writer records

The segment writer of semaphore's Go SDK keeps a metadata hash beside each set: `version`, `updatedAt`, `members`,
`pending`, `format`, and the settings it wrote under (`layout`, `mode`, `normalize`, `maxIdBytes`). There is nothing to
turn on: it is read for every segment, so the Valkey user needs `HMGET` on the `:meta` keys.

- For a segment that declares no version, a new `version` reads a snapshot again, and drops the cached answers of a
  lookup segment. A declared version is followed instead, whatever the hash says.
- A setting that differs from the relay's is warned of once. Answers do not change.

This relay reads format `1`, also when `format` is not written. Another format is not guessed at:

- A snapshot segment is not pulled and keeps its last set (unknown if it never had one).
- A lookup segment asks nothing of the store and answers by its `onError`:

```yaml
segments:
  - {name: staff, connection: main, mode: lookup, onError: notMember}   # or unknown, or member
```

The log has one line when it starts and one when it ends:

```text
WARN a segment uses an unsupported metadata format   connection=main segment=staff format=2 supportedFormat=1
INFO a segment metadata format is supported again      connection=main segment=staff supportedFormat=1
```

`/info` on the ops port shows it under `config.flagSets[].segments.dynamicStates`, in `snapshots` or `lookups`. A
`lookups` entry:

```json
{"name": "staff", "versionSource": "sdk", "sdk": {"format": "2", "formatUnsupported": true, "version": 0, "pending": false, "stale": false}}
```

To recover, upgrade the relay, or have the writer write format `1` again.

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
says `auth`. A file that holds nothing or only white space is refused at the start.

## Flag set files

A `prefix`, of a source in `flagSets.sources`, of an entry in a flag set file or of the `flags` block, is a folder, as
in semaphore: a slash ends it when it has none, so `prefix: team` holds nothing of `team-secret/`.

What the store credentials must allow:

- a `key:` entry, of the `flags` block or of a flag set file, is read without a listing: read the object (S3
  `s3:GetObject`). A source of `flagSets.sources` takes a `prefix` only, not a `key`;
- a `prefix:` source or entry is listed, then read: list the bucket and read the objects (`s3:ListBucket`,
  `s3:GetObject`).

**Upgrading (breaking change).** A flag set file with no API keys and no `public: true` used to be served without a
key. Now it is refused: the flag set is not served (not from the version served before, and not from a `cacheDir` copy
once the file is read), `/readyz` says `degraded`, `/info` counts the file in `invalidCount`, and one `error` line names
it. `degraded` is still status 200, so a load balancer that checks the status keeps sending requests.

Releases up to v0.2.0 do not know `public` and refuse a file that has it, so no keyless form is accepted by both. Change
the public flag set files together with the upgrade, in the same deploy, not ahead of it. A running older relay keeps
serving the version it read last and reports the file as invalid; one that starts with the changed file and no saved
copy does not serve the set. So:

1. stop restarts and scale-ups of the older relays;
2. add `public: true` to each flag set file that is meant to be public, or give it `apiKeys`;
3. roll out the new version at once.

A rollback has no such order: the new relay stops serving the set as soon as it reads a file without `public: true`.

Entries of `apiKeys` that are not written as text, or are blank, refuse the file too: quote a key that reads as a number,
a boolean or a date, and remove empty entries.

A flag set file says who may read its flag set:

```yaml
name: checkout
apiKeys: ["<client key>"]   # only clients with one of these keys
flags:
  - key: flags/checkout.yaml
```

```yaml
name: banner
public: true                # served to clients without an API key
flags:
  - key: flags/banner.yaml
```

A file sets `apiKeys` or `public: true`, never both and never neither. Every entry of `apiKeys` is a non-empty
string (quote a key that reads as a number or a date), and `public` is a YAML boolean. A file that breaks one of these
rules is not served, not even from the version served before, and an `error` line names it. Some faults are judged
first, as in semaphore, and then the version served before stays: a file that is not YAML or names one of its own fields twice, and a
flag set name that is not valid in a file whose only other fault is a blank key, `public` beside keys, or neither. While a flag set file is not usable, or has lost its name, an API
key or a public flag key to another file, `/readyz` says `degraded` and `/info` lists it and counts it in
`invalidCount`. For a lost API key semaphore also gives the start of the hash of the key; this relay does not. A `warn` line names each public flag set at the start and when what is served changes.
The `flags` section of the bootstrap file is not a flag set file: without `apiKeys` it stays public.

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

## Change stream

`GET /stream/v1/sse/flag/change` tells an OFREP client to fetch its evaluations again when its flag set changes or a
scheduled date passes, as semaphore does. It is off by default; `server.streams.sse.enabled: true` serves the route (404
otherwise).
The key is read from `X-API-Key`, the bearer token or the query `apiKey`. With `server.streams.sse.publicUrl` set (the
address clients reach the relay at), bulk answers hold `eventStreams` with a URL that carries the key of the caller;
without it the route is served and nothing is advertised. `server.streams` also sets the caps of
open streams and the reconnect window; `/info` of the ops listener shows the counts under `streams`.

- Each client has at most one waiting event, the newest. A client that takes no write for 10 s is closed.
- A stream whose key was removed gets no further event and ends at once, also when a write to it waits.

`GET /stream/v1/ws/flag/change` sends the names of the changed flags over a WebSocket, as semaphore does. It is off by
default; `server.streams.websocket.enabled: true` serves the route. semaphore's deprecated `/ws/v1/flag/change` is not
served.

- A browser may connect from the relay's own origin and from those of `server.streams.allowedOrigins` (`*` for all).
- The relay pings every second and closes a client that sends no pong for 60 s, one that takes no write for 10 s, one
  that 64 changes wait for, and one that sends a message above 512 bytes. `/info` counts under
  `streams.websocketClosed` those closed for a full queue, a write that timed out or a write that failed.
- With `server.inProcessEvaluation` on, a message holds the definitions of the flags, as semaphore sends them; with it
  off, names only.

Guides, each with a full example: [change streams](docs/streams.md), [stream limits](docs/stream-limits.md),
[in-process evaluation](docs/in-process-evaluation.md).

With neither stream on, no stream route exists and no stream task runs.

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

## Metrics of the relay's state

With OpenTelemetry metrics on, these go out with the process and runtime metrics. They are read from counters when
the metrics are exported; requests only add to counters. Attributes hold names of the configuration only.

| Name | Kind | Unit | Attributes | Meaning |
|---|---|---|---|---|
| `semaffore.flagsource.passes` | counter | `{pass}` | `semaphore.flagsource.source`, `semaphore.flagsource.result` (`ok`, `failed`) | Passes over each flag source, by whether they read everything of it |
| `semaffore.flagsource.last_pass.age` | gauge | `s` | `semaphore.flagsource.source` | Time since the last pass of the source that read all of it; absent before the first |
| `semaffore.flagsets.served` | gauge | `{flagset}` | | Flag sets that are served |
| `semaffore.flagsets.refused` | gauge | `{file}` | | Flag set files that are not usable |
| `semaffore.reloads.rejected` | counter | `{reload}` | | Rejected reloads of the bootstrap file |
| `semaffore.rules.failures` | counter | `{failure}` | `semaphore.flagset.name`, `semaphore.flag.name` | Failed rule evaluations; the first 100 flags that failed since the start have a series each (a flag that a reload removes keeps its own until a restart), the others share `otel.metric.overflow=true` |
| `semaffore.usage.queued` | gauge | `{record}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Usage records not written yet |
| `semaffore.usage.lost` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses refused for good, or sent and never confirmed |
| `semaffore.usage.dropped` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses given up for any reason (the bound of the owed records, or retries over with `onExhausted: drop`); those of `semaffore.usage.lost` included |
| `semaffore.segment.lookups` | counter | `{lookup}` | `semaphore.segment.connection` | Ids looked up in lookup segments |
| `semaffore.segment.cache_hits` | counter | `{lookup}` | `semaphore.segment.connection` | Those answered from the memory of the relay |
| `semaffore.segment.store_errors` | counter | `{error}` | `semaphore.segment.connection` | Failed lookup calls and snapshot pulls; not the failed background reads of held sets |
| `semaffore.log.lines.dropped` | counter | `{line}` | | Log lines dropped because the queue of the log writer was full |
| `semaffore.segment.unsupported_format` | gauge | `{segment}` | `semaphore.segment.connection` | Segments whose metadata `format` the relay does not support (semaphore `semaphore_segment_unsupported_format`) |
| `semaffore.segment.concurrency.refused` | counter | `{lookup}` | `semaphore.segment.connection` | Lookups refused by `segments.resolver.default.concurrency`; not counted in `semaffore.segment.unknown` |
| `semaffore.segment.breakers` | gauge | `{segment}` | `semaphore.segment.connection`, `semaphore.segment.breaker.state` (`closed`, `open`, `half_open`) | Lookup segments by the state of their circuit breaker |

A segment that several flag sets hold is counted once. The three counters are kept by the connection, so a reload does
not reset them; a lookup adds one to them as it is answered, and nothing else is done for the metrics on a request.

The calls to the stores are timed under the names of semaphore's client libraries, also with traces off:

| Name | Kind | Unit | Attributes | Meaning |
|---|---|---|---|---|
| `http.client.request.duration` | histogram | `s` | `http.request.method`, `url.scheme`, `server.address`, `server.port` (when the endpoint writes one), `http.response.status_code` (when there is an answer) | Each HTTP exchange with S3 |
| `valkey_command_duration_seconds` | histogram | `s` | | Each command or pipeline of the Valkey segment store and the usage exporter |
| `valkey_command_errors` | counter | | | Those that ended with an error |

## Non-goals

- JSON and TOML documents, other connection types, other retriever and exporter kinds, and notifiers.
- A bootstrap key that semaphore knows and semaffore does not implement is ignored, and one warning at the start names
  it. The start is refused when the relay cannot run without the setting: flags or usage counts through a connection of
  a type with no adapter, Sentinel, a unix socket, `tls.serverName`, an S3 `caBundleFile`.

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

## Shutdown time

From the first stop signal the relay ends, at the latest, after

    server.shutdown.drainDelay + server.shutdown.timeout + the drain window of the usage exporters + 3 s + 5 s

The number of open change streams is in none of these: they end one by one inside `drainDelay`, which lasts as long with
many of them as with none, and a connection still open at the end of `timeout` is closed, upgraded ones included,
whatever its handler is doing. The 3 s are the stop of OpenTelemetry. The 5 s are the most the process then waits at
its exit for a blocking call that still runs, a reload of a flag file for one. A second signal ends the shutdown at
once; one that comes while OpenTelemetry is stopping cuts that stop, and the wait at exit still applies.

## Known differences

- The access log has fewer fields than semaphore's: no `remote_ip`, `host`, `request` (path and query), `user_agent`
  or `request_id`. It names the route template instead. A method that is not a standard one is written `_OTHER`.
- A log line can be dropped when standard error is not read fast enough (see Logs); semaphore waits instead.
- semaphore also writes the line of the flags refused to in-process providers when a snapshot segment gets other
  members. This relay makes those forms when a provider asks, and writes the line after a change of the files only.
- The log lines are those of `tracing-subscriber`, so their keys, levels and `text` format differ (see Logs).
- The circuit breaker settings are a sub-object, `segments.resolver.default.breaker` (`enabled`, `failures`,
  `cooldown`), in place of semaphore's `breakerFailures`, `breakerCooldown` and `noBreaker`. A file that uses one of the
  old keys is refused, and the refusal names the replacement. Decided by the maintainer on 2026-12-26.
- `segments.resolver.default.concurrency` is an addition of this relay: `limit` caps the lookup calls that run at once
  on one segment connection (0 or unset: no cap). A call over it does not wait: its lookups follow `onError` with
  `STORE_ERROR`. Lookups that share a running call take no place, and a refusal does not count for the breaker.
  One warn line says when refusals begin; one info line when a call is let through 10 s or more after the last one.
- `droppedLogLines`, `flagSources.sources` of `/info` (`source`, `passes`, `failures`, `lastPass`, `lastErrorAt`, `lastError` of each
  configured place) and `flagSets[].file` (the flag set file, none for the set of the `flags` block) are additions of
  this relay.
- semaphore has no OpenTelemetry metrics of its own state; the metrics above are an addition of this relay.
- A segment name defined twice: the released semaphore takes the later of two files and refuses a file that defines a
  name twice; here the first definition stands and the flag set is served, as on semaphore `main` (see Segments;
  semaphore pull request 856, not yet in a release).

- The binary takes no command line flags but `--version`: every setting is in the bootstrap file.
- There is no manifest route, no pprof and no API that reads the usage counts.
- `POST /v1/data/collector` and `GET /v1/flag/change` are served only with `server.inProcessEvaluation: true`, and
  answer 404 otherwise; semaphore serves both always. Accepted by the maintainer on 2026-12-26: by default the relay
  serves OFREP only (BlackbirdWorks/semaphore#862). A GO Feature Flag provider that reports events or polls for changes
  needs the setting.
- Both change streams are off unless `server.streams.sse.enabled` or `server.streams.websocket.enabled` is `true`;
  semaphore has them on unless turned off. Accepted by the maintainer on 2026-12-26 (BlackbirdWorks/semaphore#862,
  BlackbirdWorks/semaphore#864).
- Each stream is an object: `server.streams.sse: {enabled, publicUrl, inactivityDelaySec}` and
  `server.streams.websocket: {enabled}`. semaphore keeps the boolean switches `server.streams.sse` and
  `server.streams.websocket`, and `server.ofrepEventStream.baseUrl` with its delay; this relay refuses them with what to
  write instead. A `publicUrl` with the stream off is refused too. Accepted by the maintainer on 2026-12-26;
  BlackbirdWorks/semaphore#864 is the same shape on semaphore's side.
- An evaluation context nested deeper than about 125 levels is refused with 400: the limit of the JSON library, which
  protects the stack. semaphore reads 10000 levels.
- A bootstrap file that does not read is told as `yaml: <path>: <reason> at line N column M`; semaphore puts the line
  and a class around the path and the reason. In `server.streams`,
  `server.inProcessEvaluation` and `server.collector` every fault of reading is told at once, as semaphore tells them;
  elsewhere in the file only the first. A key holding `:` is named up to it, since a value can be written there.
- A read of a flag file, segments file or flag set file that passes its time bound is left running, as in semaphore:
  the last good version stays, the pass goes on and `slowReads` of `config.flagSources` in `/info` counts it. The
  first pass of a place that begins before the start deadline (`startTimeout`), also of one restored from `cacheDir`,
  and each later pass before the deadline of a place that was never read are different: a request that the pass still
  waits for at the deadline is given up and counted in no `slowReads`. A read that the pass had already left running
  (see below) goes on and stays counted until it ends or reaches its own time limit. A place that a reload adds
  after the deadline has the bound from its first pass. The bound
  is the polling interval, at least 5 s and at most 30 s (30 s with the default interval of 60 s), and is not a setting of
  its own. semaphore stops reading a source whose files pass 1 GiB in one pass and changes nothing of that source; this
  relay has no such limit, and at 1 GiB of answers not yet taken it only reads no further ahead of the pass.
  While 8 reads that reached their bound still run, no new read is started; the first of them that ends wakes a pass. The `HeadObject` that asks for a named key has the same bound, and the key is then read instead; semaphore
  gives that request its store timeout of 60 s.
- A flag source or `flags` block that was never read is tried again soon: after 1 s, doubling up to an eighth of
  `startTimeout` (10 s at most), each with jitter. semaphore waits twice the polling interval or more, so with the
  defaults one failed first read ends its process (semaphore issue 859). These tries do not lengthen the wait after the
  start: a source still unread then is tried as after one failed pass. Flag sets restored from `cacheDir` count as
  read: the copy is served and the next pass comes at the usual wait. So does a `flags` block of which only refused
  files (denied, too large, invalid) are left out.
- In a flag set source, during the start, a read that hangs while other files of its kind answer is left running after
  half of `startTimeout` (a flag set file) or a quarter (a flag file or segments file), or after its read bound when
  that is shorter, so that the other flag sets are served. semaphore waits for it to the deadline and then has no time
  left for the files that come after it. A flag set that has never been served is served whole or not at all: it waits
  for every file it names to be read once. A flag set that is already served keeps moving: a new file whose first read
  has not ended is left out until it reads, as semaphore leaves it out, and every other change of the set goes live. A
  segments file of which no copy is held still keeps its flag set back, served or not, as in semaphore. A flag set
  that was never served waits for every flag file it names until that file's first read has ended: by an answer, a
  failure, or the relay's own time limit (five polling intervals, 5 min at least). Until then the read was left
  running (in the start or later), could not start (every reader busy) or was cut at the start deadline (its
  `HeadObject` too), which is no end of a read. A request that the relay's own request limit refuses is no read and
  ends no wait. After a read that ended without content (the object is missing or empty, or any failure: denied, too
  large, a store error, the time limit) the file is as one whose first read failed: left out of its set, read again at
  every pass, and no later read of it keeps the set back until one has
  given content. A complete listing of its prefix that no longer names it ends the wait too. So one object that hangs
  for good delays a never served flag set, the `flags` block included, by one time limit and the wait for the next
  pass; the set is then served without it, and the file joins when a read of it answers. While the set waits, the
  relay reports ready (`/readyz` answers 200, `degraded`) and none of its flags is served. The log has one `warn` line
  `flag source: the read of an object reached its time bound, the last good version stays`, which names the object,
  and `flag data: a flag set file is not usable`, which names the flag set file (`the flags section of the bootstrap
  file` for the block); `/info` lists the latter under `config.flagSources.invalid`, with the object in the reason, and
  counts it in `invalidCount`. A flag file that was read before serves its last good content while it is slow.
  A flag file whose first read fails outright is left out of its flag set, as in semaphore; a flag set that holds no
  copy of a segments file it names is held back. The `HeadObject` of a named key is given up after that
  quarter too (or the read bound), and the key is then read. The `flags` block leaves no read early and waits for each
  to the deadline. Until a hung flag set file answers, its keys and name are not known: another file that
  declares the same API key or name answers for it until then (a configuration error, told once both are read).
- A served flag set with API keys that is changed to `public: true` while the read of one of its files is slow is not
  served until that read ends; semaphore serves it without the slow file. Accepted difference: content read while a set
  had keys is never served without a key, so after the change the set counts as never served, its files are read again
  and it is served whole.
- `contentChecksum` of `config.flagSources` is computed by another rule: it moves when the served content moves, and its
  value is not the one semaphore shows.
- Whether a setting holds a URL is the verdict of the `url` library (the WHATWG rules), so a start that semaphore makes
  can be refused here, and the other way round. Refused here: a host whose last label is a number and that is no IPv4
  address (`http://999.1.1.1`, `http://minio.1:9000`), an IPv6 zone (`http://[fe80::1%25eth0]:9000`), a port above
  65535 and a backslash. Taken here: any number of slashes after the scheme, and spaces or line ends around the URL,
  which are removed.
- `generation` of `config.flagSources` of a flag set source restored from `cacheDir` moves at its first pass over
  unchanged files; semaphore keeps it.
- An HTTP/2 stream that the server is not polling (the client opens no send window) is reset at the write limit with
  `CANCEL`, where semaphore sends `INTERNAL_ERROR`. A handler that is still running gets `INTERNAL_ERROR`, as in semaphore.
- On SIGHUP, a removed API key of the `flags` block is refused at once, also while a store hangs; an added one gets the
  content held when the next pass of the block that ends delivers, as in semaphore. With no key in common between the
  old and the new list, the new keys apply at once. An earlier SIGHUP that changed `flags.sources` or `flags.segments`
  and still waits for its pass keeps an added key refused until that pass (next point). After a start from a `cacheDir`
  copy, an added key also stays refused while every pass is abandoned because the store does not answer.
- When the same SIGHUP also changed `flags.sources` or `flags.segments`, what was read from the old files is served only
  to keys that were there before and after, until one pass under the new block has read all of its files. A key that is
  new is refused until then. A pass that could not list or read one of the files, or that the request limit held back,
  does not count, so a file that stays unreadable or invalid keeps the new key refused; the log names it. This rule keeps
  old content from new keys. With no key on both sides nothing old is kept: the flag set starts as at a start of the
  relay, refused until its first pass, which serves what it could read, also when that is not every file.
- A SIGHUP that removes every API key of the `flags` block drops the flag set at once and serves it again, without a
  key, only with what a pass reads under the new block; until then it is refused. semaphore serves the old state until
  that pass ends, and then publicly the last good version when the new block cannot be read.
- A `cacheDir` copy of the flag set of the `flags` block that was saved under API keys is not restored when the block
  has no keys, and one saved public is not restored when the block has keys.
- A `cacheDir` written by semaphore, or by a relay older than the saved-copy format that records where a flag set was
  read from, is not read. Its files are left as they are (at most a `LOCK` file is added), nothing is saved into it and
  the relay runs without a cache directory; one warning at start names it. To have a saved copy, name an empty
  directory.
- A `cacheDir` copy of the flag set of the `flags` block is restored only when the block names the same `sources` and
  `segments` as when it was read; otherwise the log says so and the set starts as without a copy. A copy saved while content read under other ones may have
  stood in (a file of the new block not yet listed or read) records none, so it is not restored: after a restart the set
  starts as without a copy until a pass reads it. The settings of the connections are not compared. semaphore restores
  the copy without this check.
- A `cacheDir` copy of a flag set file is restored only under a `flagSets.sources` prefix that covers the one it was
  read under (the same or a wider one). A narrowed or renamed prefix does not restore it.
- A public flag set whose flag set file has a problem that is known before its files are read (a prefix that cannot be
  listed, for one) reads for itself what a flag set with API keys read from the same object; semaphore reads nothing for
  it.
- A SIGHUP that arrives while flag sets are still being restored from `cacheDir` at the start is applied when the restore
  ends. Once the restore has run for the pass timeout (the larger of five minutes and five polling intervals), it stops
  waiting for segment stores; reading the copy and parsing its files are not bounded by that time. Until the restore ends
  the keys of the start stay in force.
- A connection of HTTP/2 that has carried a change stream, open or ended, is closed when its socket takes nothing for
  the 10 s of one write, the other requests on it with it; semaphore resets the stream.
- An event of the data collector nested deeper than about 125 levels refuses the request with 400: the limit of the
  JSON library, which protects the stack. semaphore reads 10000 levels.
- The data collector bounds the bodies in flight: a body over the share of its flag set, or over the total, is answered
  503. semaphore has no such bound. With an exporter of events, an event is also dropped and counted `oversized` when
  the copies of the values and maps of its request, strings included, would pass 16 times the body and 64KiB.

## Limits of a targeting rule

The text of a rule is limited in both forms. The work and memory of an evaluation have a budget for JSON Logic only.
The query language has none: its work grows with the number of terms times the size of the context, and nothing but the
limit of the rule text and of the request body bounds it (many `co` terms on one large attribute each scan it).

| limit | query language | JSON Logic |
|---|---|---|
| length | 8 MiB | 1 MiB |
| nesting | 200 levels | 64 levels |
| size | 100 000 tokens, 500 000 list elements | 10 000 nodes, 4 times the length of the text |
| attribute path | 32 names | |
| `segment()` terms | 32 | 32 |
| work of one evaluation | | 100 000 steps |
| values made by one evaluation | | 16 MiB |

A rule over a limit of its text is refused when the flags are loaded, with an error that names the limit. A JSON Logic
rule that reaches a limit while it is evaluated does not match: the flag goes on to its next rule or its default, and the
relay logs an `error` line with the flag set, the flag and the index of the rule ("needs more work or memory than the
limit allows"). At most five such lines are logged each second for the whole relay; `suppressed` on a line is the number
of failures of the second before it that were left out.

A step is one element that an operator reads or makes, or 64 bytes of text. Values of more than 16 MiB asked for at
once are refused before they are built; values made a little at a time run out of steps first.

A rule evaluation that takes 10 000 steps or more, and a JSON Logic rule of 1 000 nodes or more, is costly: the relay
logs a `warn` line `costly rule` with the flag set, the flag, the index of the rule, its `kind` (`jsonlogic` or
`query`), its `steps` and `nodes` (at most one a second).

The 100 000 step limit is for JSON Logic. The query language has no step limit, as in semaphore: each term is evaluated
at most once, so its steps grow with the rule (terms and list elements, both limited at load) times the text of the
context that the comparisons read (limited by the request body limit). A query rule can therefore pass 100 000 steps,
and shows so in `mostSteps`. `GET /info` of the ops port then has `rules`, left out while every rule is cheap
and evaluates:

```json
"rules": {"failures": 3, "overBudget": 1, "mostSteps": 100000, "mostNodes": 1200}
```

`failures` counts the rule evaluations that failed since the relay started, `overBudget` those of them that reached a
limit of work or memory, `mostSteps` and `mostNodes` the most steps that a costly rule took and the most nodes that one has. To find the rule, read the
`error` and `warn` lines, which name it.

## Checking files before upload

`semaffore check <bootstrap.yaml> [folder]` reads the files with the code the relay reads them with. The folder is laid
out as the bucket or directory of the flag connection. When the file declares several connections that flags can be
read from, one folder cannot stand for all: give `--connection-folder NAME=FOLDER` for each flag connection instead, or the folder is
not read and a `not checked:` line says so. Without a folder only the bootstrap file is checked. No connection is dialled, no secret reference is resolved and nothing is written.

```shell
$ semaffore check bootstrap.yaml ./bucket
error: flags/checkout.yaml: line 1: new-cart.defaultRule: missing default rule (named by flagsets/checkout.yaml)
warning: flags/search.yaml: unknown key ranking.defaultRul is ignored
```

It tells the problems of the flag set files and of the files they name, the flag set files that lose a name, API key
or public flag key to another one (both as `/info` lists them), and, as warnings, the keys that are ignored and the
OpenTelemetry settings that are not supported. A rule that uses a segment nobody defines is a warning, in the words
of the start. A segment definition that its connection cannot serve is a problem (exit code 1), although the start
serves the rest and only warns: the segment would be silently missing.

The start stops at the first fault of a file; `check` goes on. Every flag set file is read, also one that is refused or
loses its name, and so are the files that its sound entries name (an entry with exactly one usable `key` or `prefix`,
on a connection that holds files). Each flag and each segment definition is judged on its own, a repeated key is told
and the rest is still judged, and each broken rule has its key path and, where the file writes it, its line. In the
bootstrap file and in a flag set file a key is named only where it stands directly among settings (a key that no
setting has is named there, so do not write a secret where a setting name belongs) or is a name you choose, such as
that of a connection. Below a setting that takes a value or a list, and below a key that no setting has, no key is
named; neither is an unknown key of `auth` or of a secret reference. The one `client` block that is read further is
that of a Valkey connection: a name there that is no option, or an option that is refused, is named up to its first `:`
and without its value, directly in the block and below `dialer`, `dialer.resolver` and `dialer.keepAliveConfig`; below
any other option no key is named. An `ignored:` line names the keys of a `client` block, as the start does. A
connection or exporter name is shown up to its first `:`. Control characters from a file are shown escaped. The
`SEMAPHORE_*` overrides apply as at a start.

The bootstrap file is judged by the same rules as at a start, with the same words. A file the start refuses is read
field by field: a refused value, an unknown key or a repeated key costs only its own field, so every other field and
list element is still read and judged, with the place it has in the file. Every value that does not decode and every
required field that is missing is told, and beside them every broken rule of what does decode, the rules of the
listeners, connections and usage exporter that only the wiring knows among them, and the warnings. The flag files are
checked with what reads of the file. What could not be checked for a fault elsewhere, and what needs a secret, a store
or a file of the relay's host, is named in a `not checked:` warning. A start can also still fail on a listen address
that cannot be bound or a store that does not answer.

Flags, segment definitions, the entries of a flag set file and the key settings of one are judged in the same way: a
value that does not decode hides no rule of the values beside it. A rule of what is written together (a secret names
one place, `certFile` and `keyFile` go together, a setting is for a dynamic segment) still counts such a value as
written; no rule is told of what the value holds. An entry with a value that does not decode has its files unread, and
a `not checked:` line says so.

Some findings have no line: one about a whole file or place (it cannot be read or listed, is not text, is over a
bound), about something the file does not write, about an admin key that a flag set also has, and a warning. The
warning about a segment that is used and not defined is told for flag sets that are built.

What `check` does not tell until something else is mended:

- At most 20 faults and 20 broken rules of one flag or definition are told, each kind on its own, so that refused
  values never crowd out broken rules; a line says how many more of each there are. A bootstrap file tells 20 refused
  values and counts the rest, and all its broken rules. Of a flag set file 20 faults and 20 broken rules are told, and
  20 repeated keys and 20 unknown keys of a file; a line says when there are more. A file whose aliases multiply to
  more values than are read says that parts of it are not checked.
- A file that the YAML parser cannot read (a syntax error, a second document, a file too deep or too large) has that
  one fault, with a line only when the parser gives one. A flag set file is read for its first document alone, as
  semaphore reads it: what follows that document is not checked.
- A connection or exporter whose `type` or `kind` is missing or does not read: its other settings have no meaning
  without it, and only its name is judged.
- Credentials whose `type` does not read: which keys that type takes is not judged.
- A flag without any variation: the names that its rules use are not judged.
- A fault that needs the parts of the relay (the listeners, their certificates and keys) is not told while another line
  names `server.listeners`, and of an exporter's settings that only the start reads one is told of each group at a time.

A key that is written twice below a value (a member id of a segment, a variation or metadata value) is told with the
path up to that value and its line, never by its name.

| exit code | meaning |
|---|---|
| 0 | nothing is wrong; there may be warnings |
| 1 | at least one problem |
| 2 | wrong arguments |

## Build, test, lint

Uses [Task](https://taskfile.dev). Set `CARGO_TARGET_DIR` to build outside the repository.

```shell
task build
task test
task lint   # clippy with -D warnings
task fmt-check
```

`SEMAPHORE_SRC=/path/to/semaphore task test` also walks every in-scope YAML example of a semaphore checkout.

## Development

Every change is a pull request; the CI check `ci-ok` must be green. Each CI job has a task of the same name:

| task | CI job |
|---|---|
| `task fmt-check` | fmt |
| `task lint` | clippy |
| `task test` | test (golden, corpus, replay) |
| `task test-emulator` | emulator (needs Docker) |
| `task deny` | deny (needs cargo-deny) |
| `task secrets-check` | secrets (needs gitleaks) |
| `task build-release` | build |
| `task coverage` | the tests instrumented, and coverage (needs cargo-llvm-cov, [toolkit](https://github.com/BlackbirdWorks/toolkit) v0.2.4 and Docker) |
| `task workflows-check` | actionlint, zizmor |
| `task release-check` | none (configuration check) |
| `task release-snapshot` | none (the release workflow's dry run; needs the release tools) |
| `task bench` | the workflow `bench`: `main`, nightly, label `bench` (a report, never a gate) |
| `task ci` | all the required ones but the coverage floor (`task coverage`) |

The nightly workflow runs Miri on the pure crates and AddressSanitizer on the workspace.
The fuzz targets, their seeds and dictionaries, and what to do with a crashing input are in [fuzz/README.md](fuzz/README.md).
The claude-review workflow posts one review comment on the owner's pull requests; it is a report, never a gate.

## Releases

- Image: `ghcr.io/blackbirdworks/semaffore` for `linux/amd64` and `linux/arm64` (distroless `cc` base, glibc, runs as
  the non-root user, listens on port 1031). Tags: `vX.Y.Z`, and for a stable release also `vX.Y`, `vX` and `latest`,
  each moved only forwards: a patch release of an older line moves only its own `vX.Y` (and `vX` while it is the
  highest of that major), never `latest`. A tag appears only after the image was signed, attested and verified.
- Archives (`tar.gz`, both architectures) with `LICENSE`, `NOTICE` and `THIRD_PARTY_LICENSES.txt`, `checksums.txt`, SBOMs
  (they list the crates of the binary) and a keyless cosign signature of the checksums are attached to the GitHub Release. The image and the archives carry
  build provenance attestations.
- One version, the tag. A release is cut by running the `Release` workflow by hand on `main` and choosing a `bump`
  (`major`, `minor` or `patch`) from the highest stable tag (the first release is `v0.1.0`). The binary gets the version
  at build time (`SEMAFFORE_VERSION`), so `semaffore --version` and the version header report the tag, and no commit is
  made. `dry_run` is on by default: it prints the tag, builds everything and publishes nothing. See
  [docs/releasing.md](docs/releasing.md) for the steps, what is published and how to verify it.
- Repository settings the workflow relies on (they are not in the repository): an environment named `release` whose
  deployment branches are limited to `main` (the jobs that create the tag, push, sign, verify and publish declare it, so
  a run started on any other ref cannot reach them even with an edited copy of the workflow file), and `main`
  protected with `ci-ok` required. A tag ruleset on `v*` is possible only if it lets the workflow create the tag: the workflow pushes it with the Actions token, so the ruleset must list the GitHub Actions app as a bypass actor for tag creation (otherwise the `create-tag` job is refused).
- Verify a release. Every signature and attestation is made by the workflow file as it is on `main`:

  ```sh
  IDENTITY=https://github.com/BlackbirdWorks/semaffore/.github/workflows/release.yaml@refs/heads/main
  ISSUER=https://token.actions.githubusercontent.com
  # image (by tag; the digest it resolves to is what is checked)
  cosign verify ghcr.io/blackbirdworks/semaffore:vX.Y.Z \
    --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
  gh attestation verify oci://ghcr.io/blackbirdworks/semaffore:vX.Y.Z --repo BlackbirdWorks/semaffore \
    --cert-identity "$IDENTITY" --cert-oidc-issuer "$ISSUER" \
    --source-ref refs/heads/main
  # archives: the checksums are signed, the archives match them
  cosign verify-blob checksums.txt --bundle checksums.txt.sigstore.json \
    --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
  sha256sum -c --ignore-missing checksums.txt
  gh attestation verify semaffore_X.Y.Z_Linux_x86_64.tar.gz --repo BlackbirdWorks/semaffore \
    --cert-identity "$IDENTITY" --cert-oidc-issuer "$ISSUER" \
    --source-ref refs/heads/main
  ```

- When a run fails, what is left behind and what to do (rerun = start `Release` again on `main`, `dry_run` off; when
  the highest stable tag already points at the commit, the plan uses that tag and creates nothing, whatever the `bump`;
  a tag on another commit only sets the base of the next version; a version whose release is public is refused):
  - `plan` fails: nothing is left. Fix the cause and start again.
  - `build` fails: nothing is left (no tag yet). Fix the cause (for example a stale `Cargo.lock`) and start again; if
    the fix is a commit, bump nothing: the tag does not exist.
  - tag created, then `release` fails: a tag on `main` without a release, maybe a draft release with files and a
    staging image tag. Start the workflow again on the same commit; GoReleaser deletes the draft of the same tag (`replace_existing_draft`) and creates a new one. If the fix needs a
    new commit, delete the tag (`gh api -X DELETE repos/BlackbirdWorks/semaffore/git/refs/tags/vX.Y.Z`) and the draft
    first, or bump the version.
  - `release`, signing or `verify` fails: a draft release and no version tag on the image. The job `cleanup-staging`
    deletes the staging image of that run (`staging-<version>-<run id>`, the package version whose only tag it is); it
    never deletes a version that carries another tag. Fix the cause and start again (do not re-run the jobs of that
    run: its staging image is gone). `verify` runs the image of both platforms by digest and the binary of both
    archives and compares each `--version` with the tag, so a binary built without the version fails here.
  - `publish` fails: re-run the failed job of that run; every step sets the same digest again. The order is the
    version tag, the moving tags (`vX.Y`, `vX`, `latest`), and the release is made public last, so a public release
    always has its image tags.
  - Remove leftover staging images by hand (a failed cleanup, a cancelled run): `gh api --paginate /orgs/BlackbirdWorks/packages/container/semaffore/versions |
    toolkit release staging-versions` prints the ids of the package versions whose tags are all `staging-*`, then
    `gh api -X DELETE /orgs/BlackbirdWorks/packages/container/semaffore/versions/<id>` for each. A released image keeps
    its `staging-*` tag: GHCR deletes whole package versions, there is no call that removes a single tag, and the
    version also holds `vX.Y.Z`, so the command never selects it. That tag is harmless: it is not a version and no
    tool resolves it.
- Pre-releases publish the image under `vX.Y.Z-rc.N` only and are marked as pre-releases on GitHub.
- The release logic (version plan, tag creation on rerun, moving image tags never backwards, release gates, verification, prebuilt binaries, the PGO steps) is `toolkit` and is tested in `BlackbirdWorks/toolkit`; this repository holds only the training workload (`.github/pgo-workload.yaml`). CI does not build the release: a dry run of the release workflow does. `task release-check` checks the configuration, `task release-snapshot` builds a snapshot into `dist/`.

## Rules

The working rules are in [AGENTS.md](AGENTS.md): the repository's own rules ("Rust rules": invalid states
unrepresentable, errors as values, borrowing, async discipline, dependencies, visibility, tests, tools; tracing; the
differential test; benchmarks), the "Testing" section (injectable time and I/O, table tests, fuzzing, community
defaults) and the Rust guidelines copied from the minimaxir gist, under which the repository's rules win.
