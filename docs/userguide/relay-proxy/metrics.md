# Metrics

The relay sends metrics about itself over OpenTelemetry (OTLP): memory, CPU, flag loads, segment lookups, usage export and more. They are off until you set an OTLP endpoint, and there is no Prometheus `/metrics` endpoint.

## Switch it on

In the bootstrap file:

```yaml
observability:
  tracing:
    otlpEndpoint: http://otel-collector.internal:4318
    serviceName: semaffore
```

Or with environment variables:

```shell
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.internal:4318
export OTEL_SERVICE_NAME=semaffore
```

- The relay speaks OTLP `http/protobuf` only. Use the HTTP port (`4318`), not the gRPC port (`4317`).
- The endpoint switches on traces as well. For metrics only, set `OTEL_TRACES_EXPORTER=none`. You then lose `http.server.request.duration`.
- Metrics are sent every 60 seconds. Change it with `OTEL_METRIC_EXPORT_INTERVAL` (milliseconds).
- The start log and `openTelemetry` on `/info` show what is on.

## Send them to Datadog

The Datadog Agent (7.32.0 or later) takes OTLP over HTTP once you turn on its OTLP receiver. In `datadog.yaml`:

```text
otlp_config:
  receiver:
    protocols:
      http:
        endpoint: localhost:4318
```

This fits an Agent and a relay on the same host: only that host can send to it. If the relay is in another container or pod, the Agent must listen on `0.0.0.0:4318`. Do not let that port be reached from outside your network. On the Agent container:

```text
DD_OTLP_CONFIG_RECEIVER_PROTOCOLS_HTTP_ENDPOINT=0.0.0.0:4318
```

Then point the relay at the Agent. On the same host:

```shell
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
```

With containers, use the name or address of the Agent instead of `localhost`; in Kubernetes, the node address. See [OTLP ingestion in the Datadog Agent](https://docs.datadoghq.com/opentelemetry/setup/otlp_ingest_in_the_agent/) for Helm and Operator settings.

With an OpenTelemetry Collector, enable the `http` protocol of its `otlp` receiver (port `4318`) and set the endpoint to the Collector.

## Metrics

A counter only goes up while the process runs. It starts again at zero after a restart.

### Process and runtime

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `process.memory.usage` | up-down counter | `By` | | Memory the process holds in RAM (resident set size). | Always |
| `process.memory.virtual` | up-down counter | `By` | | Virtual memory size. | Always |
| `process.cpu.time` | counter | `s` | `process.cpu.state`: `user`, `system` | CPU time used. | Always |
| `process.thread.count` | up-down counter | `{thread}` | | Threads of the process. | Always |
| `tokio.runtime.workers` | gauge | `{thread}` | | Worker threads that run requests. | Always |
| `tokio.runtime.alive_tasks` | gauge | `{task}` | | Tasks started and not yet finished. | Always |
| `tokio.runtime.global_queue_depth` | gauge | `{task}` | | Tasks waiting in the shared queue for a worker. | Always |
| `semaffore.log.lines.dropped` | counter | `{line}` | | Log lines dropped because the log reader was too slow. | Always |
| `http.server.request.duration` | histogram | `s` | `http.request.method` (`_OTHER` for an unusual method), `url.scheme`: `http`, `https`, `network.protocol.name`: `http`, `network.protocol.version`, `http.route`, `http.response.status_code` | Time to serve each request of the main listener, but not of the health probes or `skipPaths`. `http.route` is the route pattern, never the path. | Traces are on too, after the first such request |

`http.server.request.duration` does not time:

- `/health`, `/livez`, `/readyz` and `/startupz`;
- paths that match `observability.tracing.skipPaths`, so a path that you leave out of traces is also left out of latency and request counts;
- anything on the ops listener, such as `/info`.

It times every other request of the main listener, also the ones that traces sampling drops.

### Flag sources and flag sets

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaffore.flagsource.passes` | counter | `{pass}` | `semaphore.flagsource.source`, `semaphore.flagsource.result`: `ok`, `failed` | Reads of each flag source. `ok` means everything was read. | Always |
| `semaffore.flagsource.last_pass.age` | gauge | `s` | `semaphore.flagsource.source` | Seconds since the last read that got everything. | After the first such read of that source |
| `semaffore.flagsets.served` | gauge | `{flagset}` | | Flag sets being served. | Always |
| `semaffore.flagsets.refused` | gauge | `{file}` | | Flag set files that cannot be used. | Always |
| `semaffore.reloads.rejected` | counter | `{reload}` | | Reloads (`SIGHUP`) rejected because an admin key could not be loaded, or ended by an internal fault. Other refused reloads are only in the error log. | Always |
| `semaffore.rules.failures` | counter | `{failure}` | `semaphore.flagset.name`, `semaphore.flag.name` | Rules that failed to evaluate. The first 100 flags are named; the rest share one series with `otel.metric.overflow`: `true`. | After the first failure |
| `semaffore.flagsource.lanes` | gauge | `{task}` | | Tasks that read the flag sources and run now. A drop without a reload means a task failed; it is started again after a wait, and its flag sets are served as last read meanwhile. A drop that does not come back is the problem signal. | Always |
| `semaffore.flagsource.lanes.started` | counter | `{task}` | | Tasks started to read the flag sources: at the start, when a reload adds or replaces a source, and when a failed task is started again. A count that keeps rising without reloads means a task keeps failing. | Always |
| `semaffore.flagsource.requests.refused` | counter | `{request}` | `semaphore.flagsource.connection` | Requests not made because `maxRequestsPerSecond` of the connection was reached. A steady rise means the limit is too low for your flag files. | A connection has a request limit |
| `semaffore.configsync.checks.running` | gauge | `{check}` | | Checks for a newer configuration that clients asked for and that run now. Staying high means reads of the flag source are slow. | Always |
| `semaffore.loader.documents.parsed` | counter | `{document}` | | Fetched documents parsed. A steady rise with no changes to your files means they are read again and again. | Always |
| `semaffore.loader.queries.parsed` | counter | `{query}` | | Distinct rule queries of each flag file parsed, added up. A query that another file already has is counted again, though it is not parsed anew. A query that does not parse is counted once for each rule that has it. | Always |
| `semaffore.loader.flag_merges` | counter | `{merge}` | | Times the flag files of a flag set were put together again. | Always |
| `semaffore.loader.set_files.held` | gauge | `{file}` | | Flag set files held in memory. | Always |
| `semaffore.loader.segment_providers.held` | gauge | `{flagset}` | | Flag sets with segments set up. | Always |
| `semaffore.loader.entry_lists.held` | gauge | `{listing}` | | Listings of flag file entries kept, to use while a listing fails. | Always |

### S3

One series for each S3 connection. `semaphore.flagsource.connection` is its name in your configuration.

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaffore.s3.operations` | counter | `{operation}` | `semaphore.flagsource.connection`, `semaphore.s3.operation`: `list`, `get`, `head` | Operations sent to S3. A listing counts once for each page. | An S3 connection is configured |
| `semaffore.s3.retries` | counter | `{request}` | `semaphore.flagsource.connection` | Requests sent again after a transient failure. | An S3 connection is configured |
| `semaffore.s3.holds` | counter | `{answer}` | `semaphore.flagsource.connection` | Throttling answers whose `Retry-After` header asked for a wait. The relay sends nothing to that connection until the wait is over. | An S3 connection is configured |

### Segments

`semaphore.segment.connection` is the name of the connection in your configuration.

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaffore.segment.lookups` | counter | `{lookup}` | `semaphore.segment.connection` | Ids looked up in lookup segments. | A served flag set uses segments |
| `semaffore.segment.cache_hits` | counter | `{lookup}` | `semaphore.segment.connection` | Lookups answered from memory. | A served flag set uses segments |
| `semaffore.segment.store_errors` | counter | `{error}` | `semaphore.segment.connection` | Failed lookups, failed snapshot reads and failed background reads of held sets; a failed background read also marks its `segments hold refresh` span as an error. | A served flag set uses segments |
| `semaffore.segment.unsupported_format` | gauge | `{segment}` | `semaphore.segment.connection` | Segments whose data is in a format this relay cannot read. | A served flag set uses segments |
| `semaffore.segment.breakers` | gauge | `{segment}` | `semaphore.segment.connection`, `semaphore.segment.breaker.state`: `closed`, `open`, `half_open` | Lookup segments in each circuit breaker state. `open` means the store is not being asked. | A served flag set uses segments |
| `semaffore.segment.breaker.transitions` | counter | `{transition}` | `semaphore.segment.connection`, `semaphore.segment.breaker.state`: `closed`, `open`, `half_open` | Times a breaker moved into that state. | After the first change |
| `semaffore.segment.unknown` | counter | `{lookup}` | `semaphore.segment.connection`, `semaphore.segment.reason`: `store` (the call failed), `circuit_open` (not asked), `timeout`, `unsupported_format`, `unanswered` (no answer for this id) | Lookups that could not say whether the id is a member. Not counted: a missing set under `missingKey: unknown`, snapshot segments, and lookups refused at the concurrency limit (see `semaffore.segment.concurrency.refused`). | After the first one |
| `semaffore.segment.concurrency.refused` | counter | `{lookup}` | `semaphore.segment.connection` | Lookups not sent because the connection was at its limit of calls in flight. | After the first one |
| `semaffore.segment.lookup.duration` | histogram | `s` | `semaphore.segment.connection`, `semaphore.segment.lookup.outcome`: `ok`, `error`, `timeout` | Time of each store call for a lookup. Answers from memory are not timed. | After the first call |
| `semaffore.segment.round_trips` | counter | `{call}` | `semaphore.segment.connection` | Store calls made for lookups. One lookup request makes one call for each connection it has to ask; on a cluster one call goes out as several requests (see `semaffore.segment.lookup.sends`). | A served flag set uses segments |
| `semaffore.segment.commands` | counter | `{command}` | `semaphore.segment.connection`, `semaphore.segment.command`: `smismember`, `exists` | Commands in those calls. `exists` is asked for each id looked up in the store for a segment with `layout: keys`, and for a `layout: set` segment only under `missingKey: unknown`. | A served flag set uses segments |
| `semaffore.segment.lookup.sends` | counter | `{send}` | `semaphore.segment.connection` | Requests that carried lookups to Valkey, retries counted. On a single node it equals `semaffore.segment.round_trips`, unless a request was sent again, or a call ended with nothing sent because the store connection was still being opened (see `semaffore.segment.refused_while_dialing`) or did not open in time. On a cluster one call makes several sends (one for each slot in a transaction, one for each node for plain commands), so more sends than round trips is normal: watch for a change in the usual ratio. | A segment store is configured |
| `semaffore.segment.lookup.retries` | counter | `{send}` | `semaphore.segment.connection` | Sends made again after a network error. Only connections with a `retry` block retry, and a transaction is never sent again. Rising means the store is failing requests. | A segment store is configured |
| `semaffore.segment.cache.entries` | gauge | `{entry}` | `semaphore.segment.connection` | Lookup answers held in memory. Always at the cache size with a falling hit rate means the cache is too small. | A served flag set uses segments |
| `semaffore.segment.lookups.in_flight` | gauge | `{lookup}` | `semaphore.segment.connection` | Ids whose store lookup runs now; requests for the same id wait for that one call. Staying above `0` with no traffic means a lookup that never ended. | A served flag set uses segments |
| `semaffore.segment.members.held` | gauge | `{member}` | `semaphore.segment.kind`: `static` (written in a segments file), `dynamic` (read from a store) | Segment members held in memory. Watch it beside `process.memory.usage`. | Always |
| `semaffore.segment.snapshot.loads` | counter | `{load}` | `semaphore.segment.connection` | Snapshot sets read from the store. Rising on every refresh means the segment has no version and is read in full each time. | A served flag set uses segments |
| `semaffore.segment.snapshot.sets` | gauge | `{set}` | | Snapshot sets in memory. Growing and not coming back means replaced sets are still held. | Always |
| `semaffore.segment.metadata.reads` | counter | `{read}` | `semaphore.segment.connection` | Reads of segment metadata. While the store denies the read, it rises only at the retries: after one minute, then at twice the wait up to 15 minutes. | A served flag set uses segments |
| `semaffore.segment.inline.lists` | counter | `{list}` | | Member lists written into rules for in-process evaluation since the start. Rising fast means the flag document for clients is rebuilt often. | Always |
| `semaffore.segment.transaction.enabled` | gauge | `1` | `semaphore.segment.connection` | `1` while lookups run in `MULTI`/`EXEC`, `0` after Valkey refused it. A connection with `atomic: false` has no series: no transaction is asked for. Alert on `0`: the user lacks `MULTI` or `EXEC`. With `atomic: true` it stays `1`, and a refusal fails the lookups instead (`semaffore.segment.store_errors`). | A segment store is configured without `atomic: false` |
| `semaffore.segment.transaction.tries` | counter | `{try}` | `semaphore.segment.connection` | Finished tries of a refused transaction. Rising while `enabled` is `0` means it is still refused. | A segment store is configured |
| `semaffore.segment.node_clients.remaking` | gauge | `{client}` | `semaphore.segment.connection` | Cluster node clients being made again; `0` on a single node. Above `0` on several exports means a node does not answer. | A segment store is configured |
| `semaffore.segment.refused_while_dialing` | counter | `{lookup}` | | Store calls for lookups refused at once while the store connection was still being opened, all connections together. An open breaker refuses without counting here. | A segment store is configured |

### Usage export

One series for each exporter. `semaphore.exporter.name` is its name in `exporters:`.

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaffore.usage.queued` | gauge | `{record}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Records waiting to be written. | An exporter is configured |
| `semaffore.usage.sent` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Uses the store accepted. | An exporter is configured |
| `semaffore.usage.lost` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Uses the store refused for good, or sent and never confirmed. | An exporter is configured |
| `semaffore.usage.dropped` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Uses given up for any reason. Includes `lost`. | An exporter is configured |
| `semaffore.usage.flush_failures` | counter | `{flush}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Writes to the store that failed. | An exporter is configured |
| `semaffore.usage.flushes` | counter | `{flush}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Flush passes, also those with nothing to write. Not rising while `queued` grows means the exporter is stuck. | An exporter is configured |
| `semaffore.usage.chunks` | counter | `{chunk}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Parts of a flush that the store accepted. | An exporter is configured |
| `semaffore.usage.refused_read_only` | counter | `{flush}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Flushes refused as read-only. Alert above `0`: the connection points at a replica. | An exporter is configured |
| `semaffore.usage.ledger.flags` | gauge | `{flag}` | | Flags that have a usage counter. | An exporter is configured |
| `semaffore.usage.ledger.sets` | gauge | `{set}` | | Sets of usage counters held, one for each loaded flag set. Growing and not coming back means replaced flag sets are still held. | An exporter is configured |
| `semaffore.usage.ledger.registrations` | counter | `{set}` | | Sets of usage counters made. One is made for each flag set that is loaded, or whose flag names change. | An exporter is configured |
| `semaffore.usage.open_attempts` | gauge | `{write}` | `semaphore.exporter.name`, `semaphore.exporter.kind`: `valkey` | Writes with a lost answer, not yet known to be applied or not. Staying above `0` means the store does not answer the check. | An exporter is configured |

### Listeners

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaffore.http.server.connections.no_delay` | counter | `{connection}` | `semaphore.listener`: `api`, `ops` | Connections accepted that send without delay (`TCP_NODELAY`), as every one should. | Always |
| `semaffore.http.server.tls.handshake_failures` | counter | `{handshake}` | `semaphore.listener`: `api`, `ops` | TLS handshakes that did not complete: not TLS, too slow or refused. A steady rise points at a client with a wrong certificate setup or at an attack. | A listener has TLS |

### Streams

Only when a change stream is turned on. `transport` is `sse` or `websocket`.

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaphore.streams.open` | gauge | `{stream}` | `transport`: `sse`, `websocket` | Streams open on this replica. | Streams on |
| `semaphore.streams.max` | gauge | `{stream}` | | Limit on open streams. `0` means no limit. | Streams on |
| `semaphore.streams.refused` | counter | `{stream}` | `transport`: `sse`, `websocket`, `reason`: `cap`, `draining`, `key_cap`, `anonymous_cap` | Streams refused with `503`. | Streams on |
| `semaphore.streams.registered` | gauge | `{stream}` | `transport`: `sse`, `websocket` | Streams that the next flag change will reach. | Streams on |
| `semaphore.streams.stale_events` | counter | `{event}` | `transport`: `sse`, `websocket` | Changes skipped because the client already had a newer state. | Streams on |
| `semaphore.streams.start_write_errors` | counter | `{stream}` | | Streams that ended before the connection took their first data; a client lost after it was buffered is not counted. | SSE on |
| `semaphore.streams.websocket.writes` | counter | `{message}` | | Change messages delivered. | WebSocket on |
| `semaphore.streams.websocket.flagsets` | gauge | `{flagset}` | | Flag sets with connected clients. | WebSocket on |
| `semaphore.streams.websocket.closed` | counter | `{client}` | `reason`: `queue_full`, `write_timeout`, `write_error` | Clients the relay disconnected. | WebSocket on |

### Data collector

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `semaffore.collector.events` | counter | `{event}` | `outcome`: `received`, `ingested`, `invalid`, `not_public`, `oversized` | Events sent to the data collector. `received` counts all of them. | `server.inProcessEvaluation: true` |
| `semaffore.collector.refused` | counter | `{request}` | | Requests answered 503 because the bytes for request bodies were taken. Alert above `0`: raise `maxBodySize` or add pods. | `server.inProcessEvaluation: true` |
| `semaffore.collector.waited` | counter | `{request}` | | Requests that waited for other bodies to be decoded. | `server.inProcessEvaluation: true` |
| `semaffore.collector.budget.free` | gauge | `By` | | Bytes for request bodies that no request holds. | `server.inProcessEvaluation: true` |
| `semaffore.collector.budget.shares` | gauge | `{share}` | | Flag sets that hold a share of those bytes. | `server.inProcessEvaluation: true` |
| `semaffore.collector.budget.share_writes` | counter | `{write}` | | Writes of the table of those shares. It rises when a flag set sends for the first time. | `server.inProcessEvaluation: true` |

### Calls to stores

| Metric | Kind | Unit | Attributes | Meaning | Exported |
| --- | --- | --- | --- | --- | --- |
| `http.client.request.duration` | histogram | `s` | `http.request.method`, `url.scheme`: `http`, `https`, `server.address`, `server.port`, `http.response.status_code` | Time of each request to S3. `server.port` and the status code are left out when there is none. | After the first request |
| `valkey_command_duration_seconds` | histogram | `s` | | Time of each Valkey command or pipeline. | After the first command |
| `valkey_command_errors` | counter | | | Valkey commands that failed. | After the first failure |

### Logs

Logs are not sent over OTLP. They go to standard error; see [Probes, logs and telemetry](probes-and-observability.md#logs). The only log metric is `semaffore.log.lines.dropped`, above.

## What to watch

For a relay behind a load balancer, start with these:

- `process.memory.usage`: steady growth, or close to the container limit.
- `tokio.runtime.alive_tasks` and `tokio.runtime.global_queue_depth`: both rising means the relay is falling behind.
- `semaffore.flagsource.last_pass.age`: much longer than your polling interval means flags are stale.
- `semaffore.flagsource.passes` with `semaphore.flagsource.result`: `failed`: rising means reads fail. A source that has had no complete read since the start has no `last_pass.age`, so only this one shows it.
- `semaffore.flagsource.lanes` and `semaffore.flagsource.lanes.started`: a drop in `lanes` that does not come back, or `started` rising without reloads, means a task that reads a flag source keeps failing. Check the error log.
- `semaffore.flagsets.refused`: above `0` means a flag set file is broken.
- `semaffore.s3.holds` and `semaffore.s3.retries`: rising means S3 is throttling or failing requests.
- `semaffore.segment.store_errors`, `semaffore.segment.unknown`, `semaffore.segment.concurrency.refused` and `semaffore.segment.breakers` in state `open`.
- `semaffore.usage.dropped` and `semaffore.usage.lost`: above `0` means usage counts are incomplete.
- `semaffore.segment.transaction.enabled` at `0`: check that the Valkey user may run `MULTI` and `EXEC`.
- `semaffore.segment.lookup.retries` rising, or a change in the usual ratio of `semaffore.segment.lookup.sends` to `semaffore.segment.round_trips`: check the Valkey nodes and the network.
- `semaffore.usage.refused_read_only` above `0`: the exporter connection points at a replica.

## Not exported

- No garbage collector figures: the relay has no garbage collector.
- No count of open files or sockets. Use your platform's metrics for that.

Next: [Deploy on Kubernetes](deployment.md).
