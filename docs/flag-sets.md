# Flag set files

A flag set file names a flag set, says who may read it and lists its flag files. `flagSets.sources` of the [bootstrap file](configuration.md#flag-sets) says where they are.

Flag set files, flag files and segments files are YAML (`.yaml`, `.yml`). JSON and TOML are not read, unlike in
semaphore: a named file of another kind is refused (`only YAML is read`), and a listing of a folder skips it.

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

A flag set that has never been served is served whole or not at all: it waits for every file it names until that file's
first read has ended: by an answer, a failure, or the relay's own time limit. A segments file of which no copy is held
still keeps its flag set back. A flag set that is already served keeps moving: a new file whose first read has not ended
is left out until it reads, as semaphore leaves it out, and every other change of the set goes live. The start retries
and the other details are in [Known differences](../README.md#known-differences).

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
