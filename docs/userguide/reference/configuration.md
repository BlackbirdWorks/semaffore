# Configuration reference

This page lists every setting of the bootstrap file, with its default. Use it to look a setting up.

The relay reads this one YAML file. Name it with `--config` or in `SEMAPHORE_CONFIG`:

```shell
semaffore --config=bootstrap.yaml
SEMAPHORE_CONFIG=bootstrap.yaml semaffore
```

SIGHUP makes the relay read the file again; settings that need a restart are listed in `/info` under `pendingRestart`.

Check it, and the files it names, without starting the relay: [check](../tooling/check.md).

## Example

Flag set files in S3, segments in Valkey, usage counts in a second Valkey, OFREP over TLS. Secrets come from the
environment or from files, never from this file.

```yaml
version: 2
connections:
  flags:
    type: s3
    bucket: my-flag-bucket
    region: us-east-1
  segments:
    type: valkey
    addresses: ["segments.example.internal:6379"]
    tls: {enable: true}
    password:
      fromEnv: SEGMENTS_PASSWORD
    startup: wait
  usage:
    type: valkey
    addresses: ["usage.example.internal:6379"]
    tls: {enable: true}
    password:
      fromEnv: USAGE_PASSWORD
flagSets:
  pollInterval: 60s
  sources:
    - {connection: flags, prefix: flagsets/}
segments:
  lru: {maxEntries: 10000, ttl: 30s, negativeTtl: 5s}
  resolver:
    callTimeout: 2s
exporters:
  usage:
    kind: valkey
    connection: usage
    eventType: usage
    flushInterval: 60s
server:
  listeners:
    - name: api
      address: ":1031"
      tls: {certFile: /etc/relay/tls.crt, keyFile: /etc/relay/tls.key}
    - name: ops
      address: ":9090"
      role: ops
```

A segment's mode (`snapshot` or `lookup`) and its connection are written in a [segments file](../configure-flags/segments.md), and a flag
set's API keys in its [flag set file](../relay-proxy/public-flag-sets.md).

## Reading the tables

- A duration is a text such as `100ms`, `60s` or `24h`, and above zero unless its row allows `0s`; a size is a text such as `64KiB` or `16MiB`.
- `<name>` is a name you choose: lower case letters, digits and `-`, starting with a letter, at most 63 characters.
  `default` is reserved.
- `[]` is each element of a list.
- A secret reference is a mapping with exactly one of the entries below. It never holds the secret itself.

| Secret reference | The value is |
|---|---|
| `{fromEnv: NAME}` | the environment variable `NAME` |
| `{fromEnvB64: NAME}` | the environment variable `NAME`, base64 decoded |
| `{fromFile: /path}` | the content of the file |

A key that is not on this page is refused. The exceptions are in [Ignored keys](#ignored-keys).

## Top level

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | number | required | Schema version; `2`. |
| `connections` | mapping | none | The stores, by name. |
| `flagSets` | mapping | none | Where flag set files are read. |
| `flags` | mapping | none | One flag set written here, named `default`. `flagSets.sources` or `flags.sources` is required. |
| `segments` | mapping | defaults | Segment lookups and their cache. |
| `exporters` | mapping | none | Usage counts. |
| `server` | mapping | defaults | Listeners, routes and limits. |
| `observability` | mapping | defaults | Logs and tracing. |
| `evaluation` | mapping | defaults | Settings of every evaluation. |
| `auth` | mapping | none | Admin keys. |
| `cacheDir` | text | none | Directory for a saved copy of the served flag data, restored at a start. It holds the API keys; keep it private. |
| `startTimeout` | duration | `60s` | Bound of the start of everything that must come up. |

## Connections

| Key | Type | Default | Meaning |
|---|---|---|---|
| `connections.<name>.type` | `s3`, `valkey`, `file` | required | The kind of store. Another type of semaphore loads only when nothing uses it. |

### S3

| Key | Type | Default | Meaning |
|---|---|---|---|
| `connections.<name>.bucket` | text | required | The bucket. Every declared `s3` connection needs one, used or not. |
| `connections.<name>.region` | text | required | AWS region. |
| `connections.<name>.endpoint` | URL | AWS | Another S3 endpoint; `http` or `https`, no user name or password. |
| `connections.<name>.pathStyle` | boolean | `false` | Path-style addressing. |
| `connections.<name>.maxRequestsPerSecond` | number | `0` (no cap) | Request limit of the connection. Also for `file`. |
| `connections.<name>.timeouts` | mapping | | Time bounds. |
| `connections.<name>.timeouts.connect` | duration | `10s` | S3: connect. |
| `connections.<name>.timeouts.request` | duration | `30s` | S3: one attempt. |
| `connections.<name>.retry` | mapping | | Retries. |
| `connections.<name>.retry.maxAttempts` | 1 to 20 | `3` | S3: attempts of one request. |
| `connections.<name>.retry.maxBackoff` | duration | `20s` | S3: longest wait between attempts. |
| `connections.<name>.requestChecksumCalculation` | `whenSupported`, `whenRequired` | `whenSupported` | AWS SDK checksum mode of requests. |
| `connections.<name>.responseChecksumValidation` | `whenSupported`, `whenRequired` | `whenSupported` | AWS SDK checksum mode of responses. |
| `connections.<name>.client` | mapping | none | Client library options as semaphore writes them. S3 applies `retryMode` (`standard` or `adaptive`); Valkey checks them and applies none. |
| `connections.<name>.startup` | `skip` | `skip` | S3 is checked once at start (`HeadBucket`), which only logs the result. File has no check. For Valkey see below. |
| `connections.<name>.credentials` | mapping | default provider chain | S3 credentials. |
| `connections.<name>.credentials.type` | `chain`, `static`, `assumeRole`, `webIdentity` | `chain` | Provider. |
| `connections.<name>.credentials.accessKeyId` | secret reference | | `static`: required. |
| `connections.<name>.credentials.secretAccessKey` | secret reference | | `static`: required. |
| `connections.<name>.credentials.sessionToken` | secret reference | none | `static`. |
| `connections.<name>.credentials.roleArn` | text | | `assumeRole` and `webIdentity`: required. |
| `connections.<name>.credentials.sessionName` | text | `semaffore` | `assumeRole` and `webIdentity`. |
| `connections.<name>.credentials.externalId` | secret reference | none | `assumeRole`. |
| `connections.<name>.credentials.tokenFile` | path | | `webIdentity`: required. |
| `connections.<name>.credentials.stsEndpoint` | URL | the region's | `assumeRole` and `webIdentity`. |

The credentials need `s3:ListBucket` for a `prefix` and `s3:GetObject` for every object.

### Valkey

Segment members and usage counts. No flag files are read through Valkey.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `connections.<name>.addresses` | list of `host:port` | required | The endpoint. A cluster is found from it. |
| `connections.<name>.username` | text | none | ACL user; see [the commands it needs](../relay-proxy/s3-and-valkey.md#6-valkey-acl-permissions). |
| `connections.<name>.password` | secret reference | none | Password; with `tls` off the start warns. A file is read again: see [rotating a Valkey password](../relay-proxy/security.md#rotating-a-valkey-password). |
| `connections.<name>.db` | number, 0 or more | `0` | Database; not with more than one address. |
| `connections.<name>.tls` | mapping | off | TLS to the server. |
| `connections.<name>.tls.enable` | boolean | `false` | Turns TLS on. |
| `connections.<name>.tls.caBundleFile` | path | none | PEM file of CA certificates, trusted as well as the system roots; needs `enable: true`. |
| `connections.<name>.startup` | `wait`, `skip` | `skip` | `wait` fails the start when the server is not reachable within `startTimeout`. |
| `connections.<name>.timeouts.connect` | duration | `5s` | Bound of a connect and of a reconnect. |
| `connections.<name>.timeouts.io` | 1s to 1m | `10 * lookupTimeout` (clamped to `1s`..`1m`, so `1s` at default `lookupTimeout: 100ms`); `30s` for the usage exporter | Bound of a reply on the connection. A written value is at least `lookupTimeout`. |
| `connections.<name>.lookupTimeout` | duration | `100ms` | Bound of one lookup; `segments.resolver.callTimeout` wins when it is shorter. |
| `connections.<name>.atomic` | boolean | `true` | One lookup call is one `MULTI`/`EXEC`. Unset, a user that may not run them is served without; written `true`, that is an error. |
| `connections.<name>.retry.attempts` | 0 to 10 | none | Without a `retry` block a failed lookup is not sent again. A block turns the network retry on, unless `attempts: 0`; it works only with `atomic: false`. The number is not used. |
| `connections.<name>.retry.backoff` | at most 10s | | Checked, not used. |
| `connections.<name>.keyPrefix` | text without spaces | `semaphore:segment:` | Start of the segment keys. |
| `connections.<name>.forceSingleClient` | boolean | `false` | No cluster discovery; one address only. |

### File

| Key | Type | Default | Meaning |
|---|---|---|---|
| `connections.<name>.path` | path | required | A directory laid out as the bucket would be. |

## Flag sets

| Key | Type | Default | Meaning |
|---|---|---|---|
| `flagSets.pollInterval` | duration, 1s or more | `60s` | Time between two looks at the sources. |
| `flagSets.jitter` | 0 up to, not including, 1 | `0.1` | Spread of the interval. |
| `flagSets.maxObjects` | number, 1 or more | `20000` | Most flag set files under one source. A source with more, or with more than twice that many keys in all, is not read: its flag sets stay as they are. |
| `flagSets.sources` | list | required without `flags` | The places that hold [flag set files](../relay-proxy/public-flag-sets.md). Two entries with the same connection and prefix are refused. |
| `flagSets.sources[].connection` | name | required | An `s3` or `file` connection. |
| `flagSets.sources[].prefix` | text | none (the whole bucket or directory) | The folder of the flag set files; no leading `/`, no `..`. Only `.yaml` and `.yml` files are read, and none whose name starts with a dot. A `warn` line names `.json` and `.toml` files that are left out. |
| `flagSets.sources[].key` | text | none | One object. Refused for the connections this relay reads files from. |

### The `flags` block

| Key | Type | Default | Meaning |
|---|---|---|---|
| `flags.sources` | list | required | Flag files of the flag set `default`. |
| `flags.sources[].connection` | name | required | An `s3` or `file` connection. |
| `flags.sources[].key` | text | | One file, `.yaml` or `.yml`; no leading `/`, no `..`. Exactly one of `key` and `prefix`. A `.json` or `.toml` name passes the start checks, but the file is refused (`only YAML is read`); another extension fails the start. |
| `flags.sources[].prefix` | text | | A folder; no leading `/`, no `..`. Its `.yaml` and `.yml` files are read; other files, and names that start with a dot, are skipped. A `warn` line names skipped `.json` and `.toml` files. |
| `flags.segments` | list | none | Segments files. |
| `flags.segments[].connection` | name | required | An `s3` or `file` connection. |
| `flags.segments[].key` | text | | One segments file, `.yaml` or `.yml`; no leading `/`, no `..`. Exactly one of `key` and `prefix`. A `.json` name passes the start checks, but the file is refused (`only YAML is read`); another extension fails the start. |
| `flags.segments[].prefix` | text | | A folder of segments files, read as `flags.sources[].prefix` is. |
| `flags.apiKeys` | list of texts | none (public) | Keys that may read the flag set; no blank and no repeated key. |

A file that two entries name (a folder and then a file of it, or the same `key` twice) is read once, at the place of the
first entry that names it. The same holds for the `flags` and `segments` of a flag set file.

## Segments

How segments are written: [segments](../configure-flags/segments.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `segments.waitForStores` | boolean | `true` | `/readyz` waits for the first dial of each segment store in use, at most `startTimeout`. |
| `segments.lru` | mapping | defaults | The answer cache of lookup segments; a segment's own `lru` wins. |
| `segments.lru.maxEntries` | 1 or more | `10000` | Cached answers of a segment. |
| `segments.lru.shards` | 1 or more | none | Accepted and checked; has no effect, and a `warn` line at start names it. |
| `segments.lru.ttl` | duration | `30s` | Time a member is cached. |
| `segments.lru.negativeTtl` | duration | `5s` | Time a non-member is cached. |
| `segments.resolver` | mapping | defaults | How ids are looked up. |
| `segments.resolver.callTimeout` | duration | `2s` | Bound of one lookup call to a store. A Valkey lookup also ends at its `lookupTimeout`. |
| `segments.resolver.maxIdBytes` | 1 or more | `512` | A longer id is not looked up: it is a member of no segment, and a `warn` line says so. |
| `segments.resolver.default` | mapping | | Settings of every dynamic segment. |
| `segments.resolver.default.normalize` | `none`, `trimLower` | `none` | How an id is changed before it is looked up. |
| `segments.resolver.default.breaker` | mapping | on | Circuit breaker of the lookup segments. |
| `segments.resolver.default.breaker.enabled` | boolean | `true` | Turns it on. |
| `segments.resolver.default.breaker.failures` | 1 or more | `5` | Failed lookups in a row that open it. |
| `segments.resolver.default.breaker.cooldown` | duration | `10s` | Time it stays open before one probe. |
| `segments.resolver.default.concurrency` | mapping | no cap | Cap on lookup calls. |
| `segments.resolver.default.concurrency.limit` | 0 or more | `0` (no cap) | Calls that run at once on one connection. A call over it follows `onError`. |

A lookup segment can override the three `breaker` keys for itself, in its definition in the segments file: see
[Circuit breaker](../configure-flags/segments.md#circuit-breaker).

## Usage exporter

Counts of the evaluations, written to Valkey. Every Valkey exporter of the file runs, each with its own connection, queue and
settings, and each gets every count: one that waits for its store or fails does not delay the others. Hourly and daily
buckets cannot both be turned off.

```yaml
version: 2
connections:
  flags: {type: file, path: .}
  usage-a: {type: valkey, addresses: ["valkey-a.example:6379"]}
  usage-b: {type: valkey, addresses: ["valkey-b.example:6379"]}
flags:
  sources:
    - {connection: flags, key: flags.yaml}
exporters:
  primary: {kind: valkey, connection: usage-a, eventType: usage}
  reporting: {kind: valkey, connection: usage-b, eventType: usage, flushInterval: 30s}
```

`/info` lists each exporter under `exporters` by name: `state`, `lastError`, `queued`, `usageWritten`, `usageLost`,
`usageDropped` and `readOnly`. Two exporters that write to the same store under the same `keyPrefix` count every use
twice.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `exporters.<name>.kind` | `valkey` | required | Another kind of semaphore is ignored whole. |
| `exporters.<name>.connection` | name | required | A `valkey` connection. |
| `exporters.<name>.eventType` | `usage` | required | The only event this exporter takes. |
| `exporters.<name>.keyPrefix` | text without braces | `semaphore:usage` | Start of the usage keys. |
| `exporters.<name>.meta` | mapping of texts | none | Accepted; a Valkey exporter does nothing with it. |
| `exporters.<name>.flushInterval` | duration, 100ms or more | `60s` | Time between two writes. |
| `exporters.<name>.maxEventInMemory` | 1 or more | `100000` | Events held in memory. With several usage exporters, one that has this many records waiting writes them early. The uses of one flag in one hour are one record. A process killed without a shutdown loses what was not yet written. |
| `exporters.<name>.drainTimeout` | at most 10m | `10s` | Bound of the last write at shutdown. |
| `exporters.<name>.retry` | mapping | | Retries of a write. |
| `exporters.<name>.retry.maxAttempts` | 1 to 20 | `5` | Attempts. |
| `exporters.<name>.retry.initialBackoff` | at most 10m | `200ms` | First wait. When `maxBackoff` is written too, at most that. |
| `exporters.<name>.retry.maxBackoff` | at most 10m | `5s` | Longest wait. |
| `exporters.<name>.retry.maxElapsed` | at most 1h | `30s` | Longest total time. |
| `exporters.<name>.retry.onExhausted` | `keep`, `drop` | `keep` | What happens to the counts when retries are over. |
| `exporters.<name>.hourlyBuckets` | boolean | `true` | Count by hour. |
| `exporters.<name>.dailyBuckets` | boolean | `true` | Count by day. |
| `exporters.<name>.hourlyRetention` | duration | `168h` | How long an hourly count is kept. |
| `exporters.<name>.dailyRetention` | duration | `720h` | How long a daily count is kept. |
| `exporters.<name>.lastUsedRetention` | duration or `0s` | `8760h` | How long the last use of a flag is kept; `0s` keeps it without expiry. |

## Server

### Listeners

Without `server.listeners` the relay serves the client routes on `:1031` and has no ops listener. There is at most one
listener of each role, and one of them must be `api`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `server` | mapping | | |
| `server.listeners` | list | one `api` on `:1031` | |
| `server.listeners[].name` | name | required | Name in logs and `/info`. |
| `server.listeners[].address` | `host:port` | required | Port 1 to 65535; `:1031` is every interface. |
| `server.listeners[].role` | `api`, `ops` | `api` | `ops` serves probes and `/info`. |
| `server.listeners[].protocols` | list of `http1`, `h2c`, `h2` | HTTP/1.1 | `h2` serves TLS, with a generated certificate if none is given. `h2c` is not for TLS. |
| `server.listeners[].maxConnections` | 0 or more | `0` (no cap) | [Connection limit](../relay-proxy/bootstrap-config.md#server-settings). |
| `server.listeners[].tls` | mapping | off | Serves TLS. Give `certFile` and `keyFile`, or `cert` and `key`, or neither (self-signed). |
| `server.listeners[].tls.certFile` | path | none | Certificate; read again when the file changes. |
| `server.listeners[].tls.keyFile` | path | none | Its key. |
| `server.listeners[].tls.cert` | secret reference | none | Certificate; not `fromFile`. |
| `server.listeners[].tls.key` | secret reference | none | Its key; not `fromFile`. |
| `server.listeners[].tls.selfSigned` | mapping | | Only without the four keys above. |
| `server.listeners[].tls.selfSigned.hosts` | list, at most 32 | none | DNS names or IP addresses of the certificate. |
| `server.listeners[].tls.minVersion` | `1.2`, `1.3` | `1.2` | Lowest TLS version. |
| `server.ops` | mapping | | |
| `server.ops.swagger` | mapping | off | |
| `server.ops.swagger.enabled` | boolean | `false` | Serves the [OpenAPI document and Swagger page](../relay-proxy/probes-and-observability.md#openapi-document) on the `ops` listener, which it needs. |
| `server.ops.swagger.publicUrl` | URL | none | Where clients reach the main listener. Needs `enabled: true`. |

### HTTP/2 limits

These are fixed. One connection may have 250 requests open at once.

A client that gives up a request resets its stream, and the relay cancels it. A relay that stood still for a moment (CPU
throttling, a busy node) can read requests together with their resets. The connection stays with up to 250 such requests
waiting to be taken: as many as a client can have open. One more ends the connection with `GOAWAY`
(`ENHANCE_YOUR_CALM`), and every request on it is cut. This is the bound against a flood of opened and reset streams.
The log then has two `warn` lines: one names the limit, the other is `an HTTP/2 connection was ended with
ENHANCE_YOUR_CALM, for too many reset streams or header frames`.

A request head may be 1 MiB over HTTP/1.1 (and 4 KiB) with at most 500 header lines; over HTTP/2 the decoded header
list may be 1 MiB, with no count of its own.

### Connections

Fixed, as in semaphore: a TLS handshake that is not done after 10 seconds is closed, and every accepted connection has
TCP keep-alive on (a probe after 15 seconds of silence, then one every 15 seconds; after 9 probes without an answer the
connection is dropped).

The first request head of an HTTP/1.1 connection has 10 seconds from the end of the TLS handshake (in cleartext, from
the accept); a connection that has not sent it by then is closed with no status. This holds where HTTP/1.1 is chosen at the accept: on a
TLS connection that has not agreed on HTTP/2, and in cleartext without `h2c`.

After that, and on every other connection, one that stays silent is closed after 120 seconds, with no status:

- Over HTTP/1.1 this is the time to send a whole later request head, counted from when the relay starts to wait for it.
  So it bounds a slow head and the time between two requests.
- Over HTTP/2, and in cleartext with `h2c`, it is the longest the client may send nothing. Any frame, a PING too,
  starts it again. In cleartext with `h2c` this holds for HTTP/1.1 requests too.
- An HTTP/2 or `h2c` connection that has sent no request 120 seconds after it was accepted is closed, whatever else it
  sent; over HTTP/2 with a `GOAWAY`.
- With a change stream on, HTTP/2 connections are also pinged after 60 seconds of silence and closed when no answer
  comes within 20 seconds; the answers keep the connection. A cleartext `h2c` listener with streams has no limit on
  silence once the first request has arrived.

Keep the idle timeout of a load balancer in front below 120 seconds.

A request body of the evaluation and collector routes has 30 seconds from when it is first read. A late one is answered
(400 for evaluation, 408 for the collector), and over HTTP/1.1 the connection closes.

Over HTTP/1.1 an answer to a request whose body the relay does not read whole (an unknown path with a body, a wrong
content type, a body over the limit, a busy collector) says `Connection: close`, and the connection closes. A client
still sending may see a reset instead of the answer.

A write that makes no progress for the write timeout closes the connection: 60 seconds on the `api` listener, 10 seconds
when a change stream is on; the `ops` listener has none. The time starts again whenever the client takes something, so a
slow HTTP/1.1 client that keeps reading is not cut, however long its answer takes.

On the `api` listener a handler that has not answered within 60 seconds is dropped, and an HTTP/2 answer that has not
ended within 60 seconds is reset, also while the client keeps reading or opens no send window. A change stream has no
time limit; it is reset when it has to end (the shutdown, or its key or flag set taken away) and its client has not
let it end on its own. The `ops` listener has neither limit.

A WebSocket connection counts against `maxConnections`, and in `open` of `/info`, until it ends. The shutdown of the listeners does not wait for them. The [stream limits](stream-limits.md) bound the open streams. The shutdown closes them, and the process
waits for their close frames within `server.shutdown.timeout`.

At shutdown a connection that has sent no request yet has until it is 5 seconds old to send one, which is answered with
`Connection: close` over HTTP/1.1, and is closed then; `server.shutdown.timeout` bounds this too. A TLS connection that
has agreed on HTTP/2 is sent `GOAWAY` at once, as by semaphore.

### Requests and shutdown

| Key | Type | Default | Meaning |
|---|---|---|---|
| `server.evaluation` | mapping | | |
| `server.evaluation.maxBodySize` | 1 byte to 16MiB | `64KiB` | Largest body of an evaluation request. |
| `server.configSync` | mapping | | |
| `server.configSync.minInterval` | 1s to 2s, at most `pollInterval` | `1s` | Shortest time between two checks of the sources that clients ask for. |
| `server.allowContextDateTime` | boolean | `true` | Lets a client set the time of its evaluation. |
| `server.versionHeader` | boolean | `true` | Sends the version headers. |
| `server.hideBanner` | boolean | `false` | Accepted; this relay prints no banner. |
| `server.shutdown` | mapping | | |
| `server.shutdown.drainDelay` | at most 10m, or `0s` | `0s` | Wait between the stop signal and the stop. |
| `server.shutdown.timeout` | at most 10m | `15s` | Time open requests have to end. |

### In-process evaluation

Off by default. See [in-process evaluation](../relay-proxy/in-process-evaluation.md). `server.inProcessEvaluation: true` is the same
as `{enabled: true}`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `server.inProcessEvaluation` | boolean or mapping | off | |
| `server.inProcessEvaluation.enabled` | boolean | `false` | Serves the routes of in-process providers and the data collector. |
| `server.inProcessEvaluation.maxInlinedSegmentSize` | mapping | | |
| `server.inProcessEvaluation.maxInlinedSegmentSize.ids` | 1 to 10000 | `1000` | Ids of one segment written into rules. |
| `server.inProcessEvaluation.maxInlinedSegmentSize.bytes` | 1 byte to 1MiB | `64KiB` | Bytes of those ids. |
| `server.inProcessEvaluation.maxInlinedFlagBytes` | 1 byte to 4MiB | `256KiB` | Segment bytes of one flag. |
| `server.inProcessEvaluation.maxInlinedFlagSetBytes` | 1 byte to 64MiB | `8MiB` | Segment bytes of one flag set. |
| `server.collector` | mapping | | Applied only with in-process evaluation on. |
| `server.collector.maxBodySize` | size; `0` is the default | `16MiB` | Largest request of the data collector. It bounds its memory: see [data collector](../tracking/usage-and-collector.md). |
| `server.collector.maxEvents` | 0 or more; `0` is the default | `20000` | Most events in one request. |

### Change streams

Off by default. See [change streams](../relay-proxy/streams.md) and [stream limits](stream-limits.md). The settings beside the two
`enabled` keys are applied only while a stream is on.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `server.streams` | mapping | | |
| `server.streams.sse` | mapping | off | The OFREP event stream. |
| `server.streams.sse.enabled` | boolean | `false` | Serves it. |
| `server.streams.sse.publicUrl` | URL | none | The address clients reach the relay at; bulk answers then advertise the stream, in a URL that carries the caller's API key in its query, so proxy and client URL logs can record keys. Needs `enabled: true`. |
| `server.streams.sse.inactivityDelaySec` | seconds | none | Idle time after which a client may close the stream. |
| `server.streams.websocket` | mapping | off | The GO Feature Flag change stream. |
| `server.streams.websocket.enabled` | boolean | `false` | Serves it. |
| `server.streams.maxConnections` | 0 or more | `10000` | Open streams of the relay; `0` is no cap. |
| `server.streams.maxConnectionsPerKey` | 0 or more | half of the cap | Open streams of one API key; `0` is no limit. |
| `server.streams.maxAnonymousConnections` | 0 or more | a quarter of the cap | Open streams without a key; `0` is no limit. |
| `server.streams.reconnectMin` | at most 10m, or `0s` | `1s` | Lower end of the reconnect window; at most `reconnectMax`, unless that is `0s`. |
| `server.streams.reconnectMax` | at most 10m, or `0s` | `15s` | Upper end of the window. `0s` sends clients no reconnect hint; a refused stream then says `Retry-After: 1`. |
| `server.streams.allowedOrigins` | list of URLs or `*` | the relay's own origin | Browser origins that may open a WebSocket. |

## Observability

Metrics and traces are sent over OTLP when an endpoint or exporter is set, here or with the `OTEL_*` variables: see
[operations](../relay-proxy/probes-and-observability.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `observability` | mapping | | |
| `observability.logging` | mapping | | |
| `observability.logging.level` | `debug`, `info`, `warn`, `error` | `info` | Level of the relay's own lines. |
| `observability.logging.format` | `json`, `text` | `json` | Form of the lines. |
| `observability.tracing` | mapping | | |
| `observability.tracing.otlpEndpoint` | URL or `host:port` | none | Collector of traces and metrics; wins over the variables. |
| `observability.tracing.serviceName` | text | `OTEL_SERVICE_NAME`, then `service.name` of `OTEL_RESOURCE_ATTRIBUTES`, then `semaffore` | Service name. |
| `observability.tracing.sampler` | `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio` | `OTEL_TRACES_SAMPLER`, then `parentbased_always_on` | Trace sampler. |
| `observability.tracing.skipPaths` | list of paths | none | Paths that start no span; a `*` at the end is a prefix. |
| `observability.tracing.trustedCaller` | boolean | `false` | Trust the trace context of the caller. |
| `observability.tracing.spanAttributes` | mapping | none | Values put on evaluation spans. |
| `observability.tracing.spanAttributes.requestHeaders` | list | none | Request headers; headers that carry a credential are refused. |
| `observability.tracing.spanAttributes.flagMetadata` | list | none | Flag metadata keys. |
| `observability.tracing.spanAttributes.refusedHeaders` | list | none | More headers that never go on a span. |

## Evaluation and auth

| Key | Type | Default | Meaning |
|---|---|---|---|
| `evaluation.contextEnrichment` | mapping | none | Added to the context of every evaluation. A number that JSON cannot hold (`.inf`, `.nan`) reads as a null; quote it to send a text. |
| `evaluation.environment` | text | none | Added to the context as `env`. |
| `evaluation.disableSemaphoreMetadata` | boolean | `false` | Leaves `semaphore_cacheable` out of the answers. |
| `auth.adminKeys` | list | none | Texts or secret references. This relay has no admin route: a flag set key equal to one is disabled. |

## Ignored keys

These are read and not applied. The relay starts, and one `warn` line names them.

| Key | Why |
|---|---|
| `notifiers` | Nothing notifies. |
| `flagSets.eventAccelerator` | Sources are only polled. |
| `server.validateFlags` | No such route. |
| `server.ops.pprof`, `server.ops.pprof.enabled` | There is no pprof. |
| `server.collector.maxInFlightSize` | `maxBodySize` bounds the memory here. |
| `observability.metrics`, `observability.metrics.enabled`, `observability.metrics.legacyNames`, `observability.metrics.perFlagLabels`, `observability.metrics.perSegmentLabels`, `observability.metrics.maxSegmentLabels` | There is no Prometheus endpoint. `maxSegmentLabels` is still checked (it needs `perSegmentLabels: true`). |
| `segments.resolver.maxOverdue`, `segments.resolver.shutdownGrace` | Not used; `maxOverdue` must be 1 or more. |
| `exporters.<name>.readConnection`, `exporters.<name>.maxBytes`, `exporters.<name>.blockTimeout`, `exporters.<name>.overflowPolicy` | No read route and no byte queue. The name in `readConnection` must still be a declared connection, and bounds are still checked: `maxBytes` at most 1GiB, `blockTimeout` at most 10s. |
| `connections.<name>.pipelining`, `connections.<name>.blockingPipeline` | The Valkey client pipelines by itself. |
| `connections.<name>.flagFiles`, `connections.<name>.flagFiles[].key`, `connections.<name>.flagFiles[].prefix` | No flag files are read through Valkey. |

`maxRequestsPerSecond` of a `valkey` connection is ignored too. An exporter of a kind other than `valkey` is ignored
whole. Every `valkey` exporter runs; two that write to the same store with the same `keyPrefix` count every use twice.

## Refused keys

The start fails and says so.

| Key | Instead |
|---|---|
| `server.ofrepEventStream` | `server.streams.sse.enabled: true` with `server.streams.sse.publicUrl` and `server.streams.sse.inactivityDelaySec`. |
| `segments.resolver.default.breakerFailures` | `segments.resolver.default.breaker.failures`. |
| `segments.resolver.default.breakerCooldown` | `segments.resolver.default.breaker.cooldown`. |
| `segments.resolver.default.noBreaker` | `segments.resolver.default.breaker.enabled`, with the opposite value. |
| `server.unixSocketPath`, `server.unixSocketMode` | A listener in `server.listeners`. |
| `connections.<name>.sentinel`, `connections.<name>.sentinel.addresses`, `connections.<name>.sentinel.masterName`, `connections.<name>.sentinel.username`, `connections.<name>.sentinel.password` | The endpoint in `addresses`. |
| `connections.<name>.tls.serverName` | Refused with `tls.enable: true` only: a name in the server certificate that matches the address. |
| `connections.<name>.caBundleFile` | The CA in the system roots. |
| `exporters.<name>.rollUp` | Nothing: remove it. |

| Also refused | Instead |
|---|---|
| `server.streams.sse` or `server.streams.websocket` as `true` or `false` | `{enabled: true}` or `{enabled: false}`. |
| `startup: fail` | `startup: wait`. |
| Topology options in a Valkey `client` block, and options that have a setting of their own | The setting (`username`, `password`, `tls`, `retry`, `pipelining`, `blockingPipeline`, `timeouts`). |
| Flags or usage counts through a connection of a type this relay has no adapter for | `s3`, `file` or, for usage, `valkey`. |

## Environment variables and command line flags

A flag wins over its variable, and a variable that is set and not empty wins over the file. A variable that is empty
counts as not set, and so is an empty flag, except `--cache-dir=`, which turns the cache directory off. A value that
cannot be used fails the start, with one exception: a cache directory that cannot be used is logged and the relay
runs without one. A cache directory that is not UTF-8, from `--cache-dir` or from `SEMAPHORE_CACHE_DIR` without that
flag, does fail the start. The running relay reads no `SEMAFFORE_*` variable.

| Variable | Flag | Wins over | Values |
|---|---|---|---|
| `SEMAPHORE_CONFIG` | `--config` | | Path of the bootstrap file. |
| `SEMAPHORE_LOG_LEVEL` | `--log-level` | `observability.logging.level` | `debug`, `info`, `warn`, `error`. |
| `SEMAPHORE_LOG_FORMAT` | `--log-format` | `observability.logging.format` | `json`, `text`. |
| `SEMAPHORE_LISTEN` | `--listen` | address of the `api` listener | `host:port`. |
| `SEMAPHORE_OPS_LISTEN` | `--ops-listen` | address of the `ops` listener; adds one if the file has none | `host:port`. |
| `SEMAPHORE_CACHE_DIR` | `--cache-dir` | `cacheDir` | A directory. |
| `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` | | `server.shutdown.drainDelay` | A duration, `0s` for none. |
| `SEMAPHORE_SHUTDOWN_TIMEOUT` | | `server.shutdown.timeout` | A duration above zero. |

`-v` or `--version` prints the version, and `-h` or `--help` the flags; see
[Starting the relay](../relay-proxy/run-reload-stop.md#starting-the-relay).

The `OTEL_*` variables are in [Probes, logs and telemetry](../relay-proxy/probes-and-observability.md#supported-otel-environment-variables); where the file sets the same thing,
the file wins.

Next: [Bootstrap keys & reload](bootstrap-keys.md).
