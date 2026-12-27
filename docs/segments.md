# Segments

A flag asks `segment("name")`; a segments file says who is in it, as a list in the file or as a Valkey set.

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: beta, members: [user-1, user-2]}
  - {name: staff, connection: main, mode: lookup, onError: notMember}   # ask Valkey for each id
  - {name: audience, connection: main, mode: snapshot}                  # hold the whole set
```

## Shared and repeated segments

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
  a shared cache told once; an expired answer counts until it is asked for again or evicted. Two
  segments files that define the same lookup segment name can give two rows of the same `connection` and `name`; a row does
  not name its file.

## Sizing the answer cache

A lookup segment keeps answers in a cache so that Valkey is not asked for every evaluation. `maxEntries` is the number
of cached answers of **one segment**: with twelve lookup segments, the default of 10,000 allows 120,000 entries. Set it
for all segments in `segments.lru` of the [configuration](configuration.md#segments), or for one in the segments file:

```yaml
segments:
  - {name: staff, connection: main, mode: lookup, lru: {maxEntries: 200000}}
```

- **Memory:** about 104 bytes per entry (ids of up to 9 bytes; longer ids cost more).
- **Upper bound:** more entries than the distinct ids the segment is asked about within `ttl` (30 s by default;
  `negativeTtl`, 5 s, for a non-member) do not help the answer cache, because answers expire; only reaching the size of
  the set does (see Whole sets). The cache is split into `shards` (16), so leave some room above a small number of ids.
- **Whole sets:** when the set has no more members than `maxEntries`, the relay holds it in memory and, while it holds
  it, asks Valkey nothing for that segment on a request (it does not before its first background read, or between a
  change of version or `ttl` of failed reads and the next good read). This is the `hold` key of the segment's own `lru` (default `true`, set layout
  only). It costs about 90 bytes per member, and the whole set is read again every `negativeTtl` or half of `ttl`,
  whichever is shorter (5 s by default), by each relay.

One measurement, with twelve lookup segments of 300,000 to 1,000,000 members, one lookup per request, and 20% of the
ids getting 80% of the requests (a 24-core Linux machine with everything on it, one run):

| `maxEntries` | load | hit rate | Valkey round trips per request | CPU per request |
|---|---|---|---|---|
| 10,000 (default) | maximum | 41.5% | 0.585 | 64 us |
| 200,000 | maximum | 54.3% | 0.457 | 60 us |
| 1,100,000 (every set held) | maximum | 100% | 0 | 38 us |
| 10,000 | 20,000 req/s | 38.2% | 0.618 | 110 us |
| 200,000 | 20,000 req/s | 40.9% | 0.591 | 108 us |
| 1,100,000 (every set held) | 20,000 req/s | 100% | 0 | 83 us |

The cache of 200,000 entries was already at the limit that the lifetimes allow, so a longer `ttl` or a held set are the
only ways past it. Resident memory in the maximum load runs was 352 MiB, 541 MiB and 753 MiB.

The default stays at 10,000, the same as semaphore's.

## What the segment writer records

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
