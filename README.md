# semaffore

[![codecov](https://codecov.io/gh/BlackbirdWorks/semaffore/graph/badge.svg)](https://codecov.io/gh/BlackbirdWorks/semaffore)
[![CodeFactor](https://www.codefactor.io/repository/github/blackbirdworks/semaffore/badge)](https://www.codefactor.io/repository/github/blackbirdworks/semaffore)

A feature flag relay written in Rust: it reads YAML flag set files, flag files and segments files from S3, resolves
segments from YAML or Valkey, and answers OpenFeature clients over OFREP. It does one use case of the Go relay
[semaphore](https://github.com/BlackbirdWorks/semaphore) and reads the same YAML files; JSON and TOML are not read.

Parity baseline: semaphore v1.16.0. CI runs that release and this relay over the same stores and compares their
answers (`crates/semaffore/tests/differential.rs`, which also lists the accepted differences).

The settings are those of semaphore's bootstrap file, except that the stream settings are objects and some are off by
default: see [Known differences](#known-differences).

By default the relay serves OFREP only (a route that is off answers 404). These settings turn more on:

| Setting | Default | Routes of the main port |
|---|---|---|
| always | | OFREP (`POST /ofrep/v1/evaluate/flags` and `/{flagKey}`), `/health`, `/livez`, `/readyz`, `/startupz` |
| `server.inProcessEvaluation: true` | off | `POST /v1/data/collector`, `GET /v1/flag/change`, `POST /v1/flag/configuration` |
| `server.streams.sse.enabled: true` | off | `GET /stream/v1/sse/flag/change` |
| `server.streams.websocket.enabled: true` | off | `GET /stream/v1/ws/flag/change` |

## Quick start

`bootstrap.yaml`:

```yaml
version: 2
connections:
  flags: {type: s3, bucket: my-flag-bucket, region: us-east-1}
  main: {type: valkey, addresses: ["127.0.0.1:6379"]}
flagSets:
  sources:
    - {connection: flags, prefix: flagsets/}
exporters:
  usage: {kind: valkey, connection: main, eventType: usage}
server:
  listeners:
    - {name: api, address: "127.0.0.1:1031"}
```

This needs a Valkey server on the same machine and AWS credentials that may list and read the bucket. It serves plain
HTTP to this machine only; for production, turn on TLS for the [listener](docs/configuration.md#listeners) and for
[Valkey](docs/configuration.md#valkey), as in the [full example](docs/configuration.md#example).

In the bucket, `flagsets/checkout.yaml` (put a random key of your own in `apiKeys`):

```yaml
name: checkout
apiKeys: ["<your-api-key>"]
flags:
  - key: flags/checkout.yaml
segments:
  - key: segments/checkout.yaml
```

`flags/checkout.yaml`:

```yaml
new-cart:
  variations: {"on": true, "off": false}
  targeting:
    - {query: 'targetingKey in segment("beta")', variation: "on"}
  defaultRule: {variation: "off"}
```

`segments/checkout.yaml`:

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: beta, connection: main, mode: lookup}
```

Run it:

```shell
SEMAPHORE_CONFIG=bootstrap.yaml semaffore
```

Ask it from another terminal:

```shell
curl http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-cart \
  -H 'X-API-Key: <your-api-key>' -H 'Content-Type: application/json' -d '{"context":{"targetingKey":"user-1"}}'
```

The image is `ghcr.io/blackbirdworks/semaffore`.

## Documentation

- [Configuration reference](docs/configuration.md): every setting, default and environment variable.
- [Flag set files](docs/flag-sets.md), [segments](docs/segments.md), [limits of a rule](docs/rule-limits.md).
- [Checking files before upload](docs/check.md).
- [Operations](docs/operations.md): logs, metrics, `/info`, telemetry, connection limit, shutdown,
  [rotating a Valkey password](docs/operations.md#rotating-a-valkey-password).
- [Change streams](docs/streams.md), [stream limits](docs/stream-limits.md),
  [in-process evaluation](docs/in-process-evaluation.md).
- [Development](docs/development.md), [releasing](docs/releasing.md).

## Non-goals

- JSON and TOML documents, other connection types, other retriever and exporter kinds, and notifiers.
- A Prometheus endpoint and an admin API.

## Known differences

- semaphore also reads flag files written in JSON or TOML, and segments files written in JSON. This relay reads YAML
  only (`.yaml`, `.yml`): such a file that is named is refused (`only YAML is read`), and a listing of a folder skips it.
- The access log has fewer fields than semaphore's: no `remote_ip`, `host`, `request` (path and query), `user_agent`
  or `request_id`. It names the route template instead. A method that is not a standard one is written `_OTHER`.
- A log line can be dropped when standard error is not read fast enough (see [Logs](docs/operations.md#logs)); semaphore waits instead.
- semaphore also writes the line of the flags refused to in-process providers when a snapshot segment gets other
  members. This relay makes those forms when a provider asks, and writes the line after a change of the files only.
- semaffore forgets what it said of a slow file once the file is removed (the listing of its prefix no longer gives it,
  or no flag set names it); semaphore remembers it. A file of that name that comes back is not told to be read "again",
  and one that is slow once more has the warning of the time bound written once more.
- The log lines are those of `tracing-subscriber`, so their keys, levels and `text` format differ (see [Logs](docs/operations.md#logs)).
- The circuit breaker settings are a sub-object, `segments.resolver.default.breaker` (`enabled`, `failures`,
  `cooldown`), in place of semaphore's `breakerFailures`, `breakerCooldown` and `noBreaker`. A file that uses one of the
  old keys is refused, and the refusal names the replacement. Decided by the maintainer on 2026-12-26.
- A flag with `disable: true` and no scheduled rollout does not ask its lookup segments: its evaluation has no
  `segmentLookups` span or `semaphore.segment.*` attributes and adds nothing to the store and breaker counts. The answer
  is as semaphore's. A store that fails is therefore noticed only through the enabled flags that ask it. Decided by the
  maintainer on 2026-12-27.
- `segments.resolver.default.concurrency` is an addition of this relay: `limit` caps the lookup calls that run at once
  on one segment connection (0 or unset: no cap). A call over it does not wait: its lookups follow `onError` with
  `STORE_ERROR`. Lookups that share a running call take no place, and a refusal does not count for the breaker.
  One warn line says when refusals begin; one info line when a call is let through 10 s or more after the last one.
- `droppedLogLines`, `flagSources.sources` of `/info` (`source`, `passes`, `failures`, `lastPass`, `lastErrorAt`, `lastError` of each
  configured place) and `flagSets[].file` (the flag set file, none for the set of the `flags` block) are additions of
  this relay.
- semaphore has no OpenTelemetry metrics of its own state; [the metrics](docs/operations.md#metrics) are an addition of this relay.
- A segment name defined twice: the released semaphore takes the later of two files and refuses a file that defines a
  name twice; here the first definition stands and the flag set is served, as on semaphore `main` (see [Segments](docs/segments.md);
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

## Rules

The working rules are in [AGENTS.md](AGENTS.md).
