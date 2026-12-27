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
  a shared cache told once; an expired answer counts until it is asked for again or evicted.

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
