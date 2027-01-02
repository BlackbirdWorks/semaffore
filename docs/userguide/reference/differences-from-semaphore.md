# Differences from Semaphore

Semaffore does the S3 and Valkey relay job of [Semaphore](https://github.com/BlackbirdWorks/semaphore). Read this page if you want to use one in place of the other: it lists what Semaffore leaves out and where the two behave differently.

## Native SDK status

- For **evaluating flags** over HTTP, both relays speak OFREP identically and work with standard OpenFeature SDKs.
- For a **native control-plane SDK** (writing dynamic Valkey segments and reading Valkey usage counts), **the only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)**. **A Rust SDK will be added later.**

## Scope differences

| Area | Semaffore | Semaphore |
| --- | --- | --- |
| Document format | YAML only | YAML, JSON, TOML |
| Connections | `file`, `s3`, `valkey` | Also Redis, MongoDB, PostgreSQL, DynamoDB, GCS, Azure, GitHub, GitLab, Bitbucket, HTTP, K8s ConfigMap |
| Exporters | `valkey` usage exporter only | Usage + evaluation/tracking event exporters |
| Notifiers | None (ignored with warning) | Slack, Discord, Teams, webhook |
| CLI | The relay flags of semaphore, `SEMAPHORE_*` variables, `check` | The same relay flags, plus the `semaphore-cli` tool suite |
| Metrics | OpenTelemetry OTLP (`semaffore.*` + store metrics) | Prometheus `/metrics` endpoint |
| Admin / debug | Ops `/info` & probes only | Also admin API, manifest route, `pprof`, usage read API |
| Other routes | OFREP + opt-in `/v1/flag/change`, `/v1/flag/configuration`, `/v1/data/collector`, `/stream/v1/{sse,ws}/flag/change` (see [Endpoints](../relay-proxy/endpoints.md)) | Also `/v1/allflags`, `/ws/v1/flag/change` |

## Moving JSON or TOML files

Rewrite `.json` and `.toml` flag set, flag and segments files as `.yaml` before you move. Semaffore does not read them:

- A folder that holds such files gets one `warn` line, `JSON and TOML files are not read`, with the folder, how many files
  there are and the first few names. The line is written again when those files change.
- A file named by its `key` is refused with `only YAML is read`.
- A flag set whose folders hold no YAML flag file is not served, and its API keys answer `401`.

`/readyz` still answers `200` in these cases, so check before you move:

- [`semaffore check`](../tooling/check.md) warns about each folder that holds such files and names the first few of them.
- The log has the `warn` line above.
- `/info` lists only a flag set that is not served, with its reason. It does not list files left out of a served one.

## Configuration & runtime differences

- **Circuit breaker per segment**: A lookup segment definition takes a `breaker` block (`enabled`, `failures`, `cooldown`) that overrides `segments.resolver.default.breaker` for that segment. Semaphore has one setting for all segments; it reports `breaker` as an unknown field and ignores it, so a file whose blocks are valid on lookup segments can be written for both relays. Semaffore refuses the whole segments file for a block on a static or `snapshot` segment, an unknown key in the block or a bad value, where Semaphore serves it. `config.segmentBindings.lookups` on `/info` shows the settings in force.
- **Breaker and cache when a segments file changes**: as on Semaphore, a lookup segment whose definition did not change (`onError` aside) keeps its cached answers, its held set and the state of its breaker, and a changed definition starts empty. The `breaker` block is Semaffore's own: a change to its settings closes the breaker and keeps the cached answers. A `snapshot` segment whose definition did not change keeps its set too, without a new load from the store.
- **Late reconnect reports**: on both relays an open breaker probes at once when it sees a new count of the store's reconnects. A request that read the count earlier can report it after another request has reported a newer one. Semaphore takes the older count as a new one and revives the open breaker again, and so does the next request that reports the newer count, so one reconnect can let more than one early probe through. Semaffore only raises the count it has seen: a late report of an older reconnect count does not revive an open breaker again.
- **Reconnect on a Valkey cluster**: deliberately not Semaphore's mechanism, because the client library differs: the visible result wanted is the same, a segment answers again in the cluster's own failover time and not after the rest of `cooldown`. Semaffore starts to reconnect after one lookup that a node did not answer, or that was answered `MOVED`, `ASK` or `CLUSTERDOWN`, and goes on until the store answers; Semaphore waits for two failed calls in a row, does not reconnect on those replies and gives up after `timeouts.connect`. Semaffore does not send the failed lookups again: it asks each node that lookups failed at with `SMISMEMBER` of one of their sets about the member `semaffore:probe`, or `EXISTS` of a key beside one of theirs (the same prefix and slot, holds nothing), so the lookup user needs no further permission. Each probe waits `lookupTimeout`, as a lookup does. An answer of a node is counted, which lets the open breakers probe at once. It is counted at once when the node did not answer a probe before, or when nothing was counted for it since a lookup of it was last served: so the first time, and again after any served lookup of it. A count also ends when the node was not looked up for the age bound (twice the larger of the breaker `cooldown` and 16 s; 32 s by default), after which its next failure is counted at once. Otherwise it is counted only after a wait that doubles each time, from 500 ms to 16 s. A store that stays down therefore keeps to the breaker's `cooldown`, and one that answers probes and no lookups is soon tried no oftener than that wait.
- **Progressive rollout rounding**: Semaffore never lets a ramp pass its own start or end percentage. Semaphore can, by a rounding of floating-point numbers. Example: a ramp from 0 to 1.013 percent over 100,000,000 s (`2030-01-01T00:00:00Z` to `2033-03-03T09:46:40Z`), evaluated 1 ns before the end date for a key in bucket 1012 of 100,000 (flag `ramp-edge`, targeting key `user-169430`). Semaphore computes 1013 buckets and serves the end variation, although the same key gets the initial variation at the end date. Semaffore serves the initial variation at both times.
- **Disabled flags**: A flag with `disable: true` and no scheduled rollout does not query its lookup segments, so its evaluation has no `segmentLookups` span or `semaphore.segment.*` attributes and adds nothing to the store and breaker counts. The answer is the same as Semaphore's. A failing store is therefore noticed only through enabled flags that use it.
- **Panic log lines**: Semaphore logs the value of a panic. Semaffore logs its location only (file, line, thread or task), never the message, which can quote what a client sent.
- **Plain HTTP on a TLS port**: Semaphore answers `400`; Semaffore closes the connection with no HTTP answer.
- **TLS cipher suites and key exchange**: the order of the cipher suites is Go's, chosen once at start from the AES hardware of the relay's own machine. Semaphore also looks at what the client lists first, so a client that lists ChaCha20 first gets AES-GCM from Semaffore where Semaphore picks ChaCha20. Without a post-quantum hybrid, a client that supports P-384 gets P-384, where Semaphore takes the first curve the client lists; in TLS 1.3 this costs one more round trip if the client sent no P-384 key share. P-521 and the ECDHE CBC suites of TLS 1.2 are not offered.
- **`maxConnections` listener cap**: Semaffore adds `server.listeners[].maxConnections` (optional; remove it before using the same bootstrap file with Semaphore).
- **Valkey server certificate marked as a CA**: Semaphore accepts a server certificate with `CA:TRUE` (the default of `openssl req -x509`), whether it is itself in `tls.caBundleFile` or signed by a CA in it. The TLS library of Semaffore's Valkey client refuses it in both cases, and the connection check says so. Make the server certificate with `basicConstraints=critical,CA:FALSE` (for `openssl req -x509`, `-addext basicConstraints=critical,CA:FALSE`).
- **Refused S3 listings**: Semaffore's log line and `lastError` carry the code and message of the S3 answer (addresses, ARNs and key ids are written as `[hidden]`).
- **Logging**: Semaffore's log fields are `timestamp`, `message`, `target`, uppercase `level` and `span.{trace_id,span_id}`. If the log reader is slow, more than 16,384 waiting lines are dropped and counted (`droppedLogLines`). Semaphore waits for the reader instead and writes `logfmt` / epoch timestamps. Access logs record route templates only (no `remote_ip`, `host`, raw `request`, `user_agent`, or `request_id`).
- **`cacheDir`**: Semaffore does not read a `cacheDir` written by Semaphore (it logs a warning and runs without a cache). Use a dedicated empty directory.
- **Cache directory contents**: the cache directory is not interchangeable with Semaphore's; the manifest is JSON.
- **`.inf` and `.nan` in `evaluation.contextEnrichment`**: they read as a null. Semaphore refuses the start.
- **JSON nesting limit**: Evaluation contexts and collector events nested deeper than ~125 levels return `400`. Semaphore accepts up to 10,000 levels.
- **Data collector backpressure**: Semaffore limits how much collector data it reads at once (`maxBodySize` per flag set, `4 * maxBodySize` in total) and returns `503` over that; `server.collector.maxInFlightSize` is ignored with a warning.
- **`/info` additions**: Semaffore adds `modes`, `droppedLogLines`, `flagSources.sources`, `flagSets[].file`, `streams`, `connections`, `rules`, `publications`, `flagsetDigests`, and `heldQueryTexts`, and `metadataError` on a segment whose `:meta` hash cannot be used (the warning names the field, and is logged again when what is wrong changes; the background pass is marked failed only if it also refreshes a `snapshot` segment; a `lookup` segment with such a hash is listed for it).
- **`lastPass` in `/info`**: not shown, neither for the flag sources nor for a single source. `staleness.lastConfirmed` and `staleness.ageSeconds` follow any one source; for a single source, read its `failures` and `lastError` in `flagSources.sources`, and the `semaffore.flagsource.last_pass.age` metric (sent when an OTLP endpoint is set).
- **URL checks**: Semaffore checks URL settings by browser (WHATWG) rules.
- **Write timeout**: Semaphore bounds each answer as a whole. Semaffore closes a connection whose write makes no progress for 60 s (10 s with change streams), so a slow HTTP/1.1 client that keeps reading is not cut. An HTTP/2 answer that has not ended after 60 s, with no send window too, is reset with `CANCEL`; a change stream has no time limit, and is reset with `CANCEL` when it has to end and cannot send its end.
- **Silent connections and request heads**: Semaphore gives every request head 10 s. Semaffore gives 10 s to the first head of an HTTP/1.1 connection (on a TLS connection, or in cleartext without `h2c`), counted from the end of the handshake (in cleartext, from the accept); a later head, and any head on a cleartext `h2c` listener, has 120 s, the same as an idle kept-alive connection.
- **Silent HTTP/2 connections**: Semaphore closes one with no preface after 10 s and one with no request for 120 s, with `GOAWAY`. Semaffore closes one with no request 120 s after it was accepted, with `GOAWAY`, and one that sends nothing for 120 s with none (not a cleartext `h2c` listener with change streams). After the first request, client frames such as PING keep a connection open however long it asks nothing.
- **Request body time**: Semaphore gives the whole request 30 s. Semaffore gives the body 30 s from its first read.
- **HTTP/2 header count**: Semaphore refuses more than 500 header values. Semaffore bounds an HTTP/2 header list by its 1 MiB size only.
- **Unread request bodies**: Semaphore takes up to 256 KiB of a body its handler left unread and keeps the connection. Semaffore answers a request for an unknown path, of a wrong content type or over a limit with `Connection: close` over HTTP/1.1 and closes the connection, and a client still sending may see a reset.
- **Requests reset before they are taken**: Semaffore ends an HTTP/2 connection when more than 250 streams of it were reset by the client before the relay took them. Semaphore ends it only when more than four times its stream limit of 250 wait for a handler.
- **Unknown and refused names**: Semaphore prints the name of every unknown key, connection and OTLP header. Semaffore never prints an unknown or refused key or connection name; it shows where it is instead (see [`semaffore check`](../tooling/check.md#keys-and-names-that-are-not-shown)). For OTLP headers, the start log gives a count and where they are configured, and names no header.
- **Unknown field paths**: Semaphore names each unknown field of a flag file or segments file as `<object hash>/<key path>`, with the key in the path. Semaffore names it by the path to its mapping only, as `<connection>/<file>: f.defaultRule.<name not shown>` for a flag file and `segments[0].<name not shown>` for a segments file, without line or column, both under `unknownFields` on `/info` and in the warning log.
- **Aliased text**: Semaffore refuses a YAML document whose aliases repeat more than 64 MiB of text (`the document is too large`), since it copies each repetition. Semaphore shares the text and has no such bound.
- **Closing a WebSocket change stream**: close codes are the same as on Semaphore, with three differences. After a message that is too long (`1009`), Semaffore always drops the connection 500 ms after the close frame and reads nothing more; Semaphore reads and discards some of the rest and can end sooner. If a client loses access while a message is still being written to it, the connection is dropped with no close frame; Semaphore waits up to 20 ms for the write and, if it ends, sends `1001`. A client that falls too far behind on changes is disconnected only once the message being written to it is finished or fails; Semaphore notices as soon as the change is queued.
- **Revoked SSE clients**: no new events are made for a client that loses access. Over HTTP/1.1 it can still receive data that is already buffered for it; over HTTP/2 a stream whose send window is exhausted is reset at once.
- **Config error reporting**: A bootstrap file that does not read is reported with its first fault, as `yaml: <reason> at line N column M`. An unknown key of a connection or an exporter names that mapping before the reason, as `yaml: connections.cache: unknown field at line N column M`.
- **`SIGHUP` on `flags` block**: Removing all API keys from `flags` drops the set immediately and re-serves it publicly only after a fresh pass reads the new block.
- **S3 read timeout and ahead-buffer**: Per-file read bound is `pollInterval` clamped to `5s..=30s`, with up to 8 concurrent slow reads; `HeadObject` uses the same bound (Semaphore uses its 60s store timeout).
- **A flag set turned `public: true` while a flag file is slow**: A set that had API keys is withheld until every one of its files has been read, so it is never served with flags missing. Semaphore can serve the set without the slow file.
- **Last use of a flag at a usage flush**: Semaffore puts the time of every counted answer, or a later one, in a usage record. Semaphore counts an answer before it stores its time, so a flush that runs between the two can report the count with an earlier last use, and the time of that answer is never reported if the flag is not asked again.
- **Last use of a flag after a clock step**: Semaffore never dates a use later than the time of the drain that hands it over, and each drain starts the last use again. Semaphore keeps the start of a window in the future when a flush ran while the clock was ahead, so it dates later uses with that time until the real clock reaches it.
- **Bulk `ETag`**: Semaffore's tag is `"in-<hex>"`, a hash of what goes into the answer; Semaphore's is a hash of the answer. Each client gets one `200` after any edit of the flag set it asks, and a `flagList` in another order gets another tag, although the answer may be the same. See [client caching](../openfeature/ofrep.md#client-caching-with-etag-and-change-streams).
- **`If-None-Match` on spans**: the header sends a bulk tag back, which can be derived from an API key. Semaffore refuses to start when `observability.tracing.spanAttributes.requestHeaders` names it; a flag that names it in its own `spanAttributes` is served, and the header is left out of its spans. Semaphore records it in both cases.
- **Content checksums**: `contentChecksum` moves whenever served content changes, using a different hash recipe than Semaphore.
- **Rule size limits**: Semaffore refuses at load a JSON Logic rule of more than 10,000 nodes (every reference to a variable counts as one), or one that compiles to more than 4 times the length of its text plus 1,024 units. Semaphore has neither limit and serves such a rule. Real rules have tens of nodes.
- **Very large version numbers**: a version whose pre-release has a number of 2^64 or more is compared as a version in a rule; Semaphore refuses such a version, so the rule does not match there.
- **A lookup segment the store does not hold**: once the store says such a segment is not there, Semaphore skips its lookups for the segment's negative TTL (5 s by default) and counts them as `not_loaded`. Semaffore has no such skip and asks the store whenever its cache holds no answer, so it can send more Valkey commands and count differently.

## Reading bootstrap files

The bootstrap file is read as segments files are (see below). On unusual input:

- A number, boolean or date in free-form settings (`contextEnrichment`, a `client` block) keeps its YAML 1.2 type or is text: `since: 2024-01-01` is the text `2024-01-01`. Semaphore refuses a date.
- `.inf` and `.nan` in free-form settings are read as null: `ratio: .inf`. Semaphore refuses them.
- An empty list entry in free-form settings is a null: `ids: [a, ~]`. Semaphore refuses it.
- A key that is not text, or a null key, refuses the file: `{1: a}`.
- A file with several unknown keys, connection names or refused values is told by the mapping and an ordinal, as `flagSets: unknown key 1 of 2`, without line numbers.
- An unknown key inside a connection or an exporter is told as `yaml: unknown field`, without its place.

## Reading flag files and flag set files

Semaffore reads these into typed fields too; a file that is JSON as a whole is read as JSON. A file written as Semaphore documents it reads the same on both. On unusual input:

- A date in a variation or metadata is text, as written: `day: 2024-01-01` stays `2024-01-01`.
- An unquoted date in `apiKeys` is the key written: `apiKeys: [2030-01-01]` serves the set under that text. Semaphore refuses the file.
- A number spelling that only `yaml.v3` takes (`08`, `1__0`, `1_0e2`) is text.
- `.inf`, `.nan` and a number past the range of a float (`1e400`) are null: a variation that is one is refused as a nil value, and one inside an object or list, or in metadata, is served as `null`.
- A map key that is not text (`{1: a}`) is served as its text. An unsigned 64-bit integer is served.
- Explicit tags (`!!int`, `!!set`, custom `!` tags) do not follow `yaml.v3`.
- A null where a number or a list item is expected (`percentage: {a: ~}`, `scheduledRollout: [~]`) refuses the file.
- A second document in a file refuses it, as does other text behind a `...` end marker or behind a top-level `{...}` mapping, which Semaphore can leave unread.
- Odd merge forms are read: `<<` twice in one mapping, `<<: ~`, `<<: *name` of a list. `<<` written as a value is text. Semaphore refuses these.
- A `%YAML 1.0`, `%YAML 1.2` or unknown `%` directive is accepted in a flag file. Semaphore refuses the file.
- A `#` with no space before it, right after a quoted text, `]` or `,`, refuses the file. Semaphore reads a comment there.
- The characters NEL and U+2028 are text, not line breaks.
- The escape `\/` in a double-quoted text and a `:` on the line after its quoted key in braces are accepted.
- A syntax error is told at the line the reader gives, which can be where the unfinished part starts: a tab that indents line 2 is told as line 1, a list never closed as the line of its `[`. Semaphore often tells a later line. Segments files are the same.
- Mappings and lists nested more than 64 deep are refused in YAML, more than 128 in JSON.
- In a YAML flag file, a whole number past 64 bits (`123456789012345678901234567890`) refuses the file. Semaphore reads it as a float.
- `semaffore check` tells a file that does not read in one line, with the line and column, and reads nothing that a refused flag set file names. For a file that reads it tells every broken rule, with the line where the flag or entry starts.

## Reading segments files

Semaffore reads a segments file as YAML 1.2 into typed fields, with the booleans `true` and `false` and a leading zero as octal. A file written as Semaphore documents it reads the same on both. On unusual input:

- A number, boolean or date where text is expected is read as text: `members: [1]` is the member `1`. Semaphore refuses it.
- Explicit tags (`!!int`, `!!str`, `!!binary`, custom `!` tags) on the file or a value do not follow `yaml.v3`: Semaffore reads some files Semaphore refuses and refuses others it reads.
- U+0085, U+2028 and U+2029 are not line breaks.
- A byte order mark in front of a later line, some raw characters that are not printable and lone surrogate escapes are refused.
- A key written twice, or an alias inside its own anchor, refuses the file also where nothing reads the value.
- A `%YAML` directive or a leading `...` is accepted; a second document is refused.
- A key that is not text is taken as an unknown key.
- Mappings and lists nested more than 64 deep are refused (Semaphore: 10,000).
- Merge keys are bounded by the alias limits, not by the ratio of `yaml.v3`: a large merge that Semaphore refuses is read.
- A file with a value of the wrong type is reported with the first such fault, its line and column. Broken rules of a file that reads are all reported.

Contributors can find the full list of differences in the [Semaffore repository](https://github.com/BlackbirdWorks/semaffore).
