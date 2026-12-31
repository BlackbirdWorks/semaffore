# Segments

A segment is a named list of user, account or organization IDs, such as "staff" or "beta testers". Rules can then ask "is this user in the segment?" instead of listing IDs.

You define segments in a YAML segments file. Small lists can be written in the file; large or fast-changing ones can keep their members in Valkey. Turn a segments file on by listing it under `segments:` in a flag set file (or in the bootstrap `flags:` block).

A segments file has `apiVersion: semaphore/v1` and `kind: Segments`:

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: staff
    members:
      - alice
      - bob
  - name: beta-testers
    connection: audiences
    mode: snapshot
    layout: set
    onError: notMember
  - name: enterprise-accounts
    connection: audiences
    mode: lookup
    layout: keys
    missingKey: notMember
    onError: notMember
```

Use a segment inside a targeting rule with `targetingKey in segment("beta-testers")` (or `{"inSegment": [{"var": "targetingKey"}, "beta-testers"]}` in JsonLogic).

## Static vs. dynamic segments

| Type | Where members live | Best for |
| --- | --- | --- |
| **Static** | Inline `members:` list inside YAML | Small lists (employees, internal QA accounts) managed in git. |
| **Dynamic `snapshot`** | Pulled whole from Valkey into memory | Medium/large audiences where zero per-request store latency matters. |
| **Dynamic `lookup`** | Queried from Valkey on demand with an LRU cache | Very large or fast-changing audiences that should not sit whole in memory. |

Limits of static lists: up to `100,000` members, `4,096` bytes per member, `4 MiB` total static member bytes, segment name up to `64` bytes.

## Valkey layouts and default keys

When `keyPrefix` on the Valkey connection is omitted, Semaffore uses `semaphore:segment:`:

| Layout | Supported modes | Member key | Metadata hash key |
| --- | --- | --- | --- |
| `set` (default) | `snapshot`, `lookup` | `<prefix>{<name>}` | `<prefix>{<name>}:meta` |
| `keys` | `lookup` only | `<prefix><name>:<id>` | `<prefix>{<name>}:meta` |

You can override the member key on a segment definition with `key:`. Using the default `{<name>}` hash tag keeps a `set` segment and its `:meta` hash in the same Valkey Cluster slot.

## Failure behavior (`missingKey` and `onError`)

| Field | Values | Meaning |
| --- | --- | --- |
| `missingKey` | `notMember` (default), `unknown` | How to answer when the segment key does not exist in Valkey. |
| `onError` | `notMember` (default), `unknown`, `member` | How to answer when a lookup fails or the circuit breaker is open. |

## Caching and holding (`lru`)

Each lookup segment supports an optional strict `lru` block overriding `segments.lru`:

```yaml
segments:
  - name: enterprise-accounts
    connection: audiences
    mode: lookup
    lru:
      enabled: true
      hold: true          # keep whole set in memory where supported (default true)
      maxEntries: 50000
      shards: 16
      ttl: 30s
      negativeTtl: 10s
```

`segments.resolver.maxIdBytes` defaults to `512` bytes. IDs longer than `maxIdBytes` are warned about at most once per minute per segment (never logging the ID itself).

### Sizing the answer cache

- `maxEntries` applies **per lookup segment** (for example, 12 lookup segments with the default `10000` allow up to `120000` cached answers).
- Plan for about **100 bytes of memory per cached answer** (more for long IDs).
- Entries above the distinct IDs queried within `ttl` (`30s` default; `negativeTtl` `5s` for non-members) do not raise hit rate because entries expire — only increasing `ttl` or holding the whole set does. The cache is split into `shards` parts (default `16`), so for small ID counts set `maxEntries` somewhat above the count.
- **Whole sets (`hold: true`, default, `set` layout only)**: when a set has at most `maxEntries` members, Semaffore holds it in memory (about 100 bytes per member, refreshed every `min(negativeTtl, ttl/2)`, default `5s`, by each relay) and serves lookups without calling Valkey — except before the first background read, or between a version change or `ttl` of failed reads and the next good read.

## Circuit breaker

Configure the lookup circuit breaker under `segments.resolver.default.breaker`:

```yaml
segments:
  resolver:
    default:
      normalize: trimLower
      breaker:
        enabled: true
        failures: 5
        cooldown: 10s
```

A lookup segment can override these settings in the segments file, with a `breaker` block of the same three keys. A key
left out takes the value above.

```yaml
segments:
  - name: enterprise-accounts
    connection: audiences
    mode: lookup
    breaker:
      failures: 20
      cooldown: 2s
  - name: beta-testers
    connection: audiences
    mode: lookup
    breaker:
      enabled: false # the breaker never refuses a lookup; each call to Valkey is still bound by lookupTimeout
```

- Each lookup segment has its own breaker, with or without an override: one failing segment does not open the others'.
- When Valkey does not answer, the relay reconnects in the background and lets the open breakers probe as soon as it
  does. A standalone server needs two unanswered lookups in a row to start this, so a breaker with `failures: 1` can wait
  out its `cooldown`. On a Valkey cluster it starts with one unanswered lookup, or one told that its slot has no primary
  (`MOVED`, `ASK`, `CLUSTERDOWN`), and goes on until the failover is over, so a segment answers again without waiting for
  the rest of `cooldown`. An error reply such as `WRONGTYPE` starts nothing.
- `enabled: true` turns the breaker on for a segment when the settings above turn it off.
- `failures` must be 1 or more and `cooldown` above zero: leave a key out to take the value above.
- An unknown key in the block, a bad value, or the block on a static or `snapshot` segment refuses the segments file.
- A changed segments file applies without a restart. A segment whose definition (`onError` aside) did not change keeps
  its cached answers and held set, and the state of its breaker while the breaker settings are unchanged too; a changed
  one starts empty and closed.
- `GET /info` shows the settings in force for each lookup segment under `config.segmentBindings.lookups`.

The flat keys (`breakerFailures`, `breakerCooldown`, `noBreaker`) are refused. Breaker states (`closed`, `open`, `half_open`) are exported via the `semaffore.segment.breakers` OpenTelemetry gauge.

## Sharing and duplicate names

- **Shared across flag sets**: When several flag sets list the same segments file, Semaffore loads and caches its segments once.
- **Duplicate names inside one flag set**: The **first** definition stands (in the order of the `segments` list, keys under a prefix, and order inside each file). Later duplicates are skipped without querying Valkey, and one `warn` line summarizes `segment`, `kept`, `skipped`, `flagSetCount`, and the first 5 `flagSets`. `/info` reports conflicts under `config.flagSets[].segments.conflicts` and `conflictCount`.

## Metadata format

The Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore) maintains a `:meta` hash alongside each segment (`version`, `updatedAt`, `members`, `pending`, `format`, `layout`, `mode`, `normalize`, `maxIdBytes`, `writer`). Semaffore reads it automatically (default poll interval `5s`), so the Valkey user needs `HMGET` on `:meta` keys.

- If a segment declares no explicit `version:`, a new `version` in `:meta` triggers a snapshot re-pull or flushes the lookup cache.
- A declared `version:` in the YAML file takes precedence over `:meta`.
- A hash that records anything needs `version`, `updatedAt`, `layout` and `mode`. One that cannot be used is read as no metadata, told in one `WARN` and shown as `metadataError` in `/info`.
- Semaffore supports metadata format `1` (or missing `format`). For any other format:
  - A `snapshot` segment keeps its last known set (if never loaded, its internal state is `unknown` and passes through `onError`, so the default `onError: notMember` returns `notMember`).
  - A `lookup` segment stops querying Valkey and answers with its `onError`.
  - Semaffore logs one `WARN` when the mismatch begins, one `INFO` when it ends, sets `formatUnsupported: true` in `/info`, and reports the current count of affected segments in the `semaffore.segment.unsupported_format` gauge (which drops back down when a mismatch ends).

Next: [Writing segments & SDK](segments-sdk.md).
