# S3 flags and Valkey segments

The core production topology for Semaffore pairs **S3** (flag sets, flag rules, and segment definitions) with **Valkey** (dynamic audience membership and flag usage counters).

```mermaid
flowchart TB
  S3["S3 bucket<br/>flagsets/, flags/, segments/"] --> Relay["Semaffore relay"]
  App["Application<br/>OpenFeature SDK"] -->|OFREP| Relay
  Relay <-->|lookup, snapshot, usage| Valkey["Valkey"]
  Writer["Control plane<br/>Semaphore Go SDK"] -->|write segments, read usage| Valkey
```

::: tip Native SDK availability
To write dynamic Valkey segments with metadata/locking and read exported usage counts programmatically, the **only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)**. **A Rust SDK will be added later.** See [Writing segments & SDK](../configure-flags/segments-sdk.md) and [Flag usage & collector](../tracking/usage-and-collector.md).
:::

## 1. Bootstrap configuration

Declare both an `s3` connection for flag files and a `valkey` connection for segments and usage export. Keep passwords in environment variables or files via secret references.

```yaml
version: 2

connections:
  control:
    type: s3
    region: us-east-1
    bucket: <your-bucket>
  audiences:
    type: valkey
    addresses:
      - valkey.internal:6379
    password:
      fromEnv: VALKEY_PASSWORD
    tls:
      enable: true
    startup: wait
    timeouts:
      connect: 2s
      io: 2s
    lookupTimeout: 100ms
    # Optional; defaults to "semaphore:segment:" for segments
    # keyPrefix: "semaphore:segment:"

flagSets:
  pollInterval: 30s
  sources:
    - connection: control
      prefix: flagsets/

segments:
  waitForStores: true
  lru:
    maxEntries: 50000
    shards: 16
    ttl: 30s
    negativeTtl: 10s
  resolver:
    callTimeout: 100ms
    maxIdBytes: 256
    default:
      normalize: trimLower
      # main / after v0.3.0; on v0.3.0 omit or use breakerFailures/breakerCooldown/noBreaker
      breaker:
        enabled: true
        failures: 5
        cooldown: 10s

exporters:
  usage:
    kind: valkey
    connection: audiences
    eventType: usage
    flushInterval: 10s
    hourlyBuckets: true

cacheDir: /var/lib/semaffore/cache

server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, role: ops, address: "127.0.0.1:1032"}
```

::: warning Circuit breaker configuration
On `main` and releases **after `v0.3.0`**, Semaffore uses the `breaker` sub-object (`enabled`, `failures`, `cooldown`) under `segments.resolver.default`, and flat keys (`breakerFailures`, `breakerCooldown`, `noBreaker`) are refused. On **`v0.3.0`**, use those flat keys (or omit them to use defaults).
:::

## 2. Flag set manifest (`flagsets/checkout.yaml`)

```yaml
name: checkout
apiKeys:
  - "<your-api-key>"
flags:
  - key: flags/checkout.yaml
segments:
  - key: segments/checkout.yaml
```

## 3. Segments document (`segments/checkout.yaml`)

Mix static lists (stored right in YAML), snapshot segments (pulled whole from Valkey), and lookup segments (queried on demand with an LRU cache):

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

## 4. Flag file (`flags/checkout.yaml`)

Reference any defined segment with `in segment("...")`:

```yaml
new-checkout:
  variations:
    enabled: true
    disabled: false
  targeting:
    - name: early-access
      query: targetingKey in segment("staff") or targetingKey in segment("beta-testers")
      variation: enabled
    - name: enterprise
      query: accountId in segment("enterprise-accounts")
      variation: enabled
  defaultRule:
    variation: disabled
```

## 5. Populate segment membership

In production (or whenever updating a segment that already has `:meta` snapshot metadata written by the SDK), use the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore) (see [Writing segments & SDK](../configure-flags/segments-sdk.md)). Running `SADD` directly on an already-versioned snapshot segment leaves `:meta` unchanged, so Semaffore skips the snapshot pull and keeps serving the previous membership.

For a **fresh, unversioned test store** matching the bootstrap connection above (`valkey.internal:6379` with TLS and password auth; prompt for the password or set `REDISCLI_AUTH` in the shell rather than passing a password on the command line):

```shell
# Snapshot segment using layout: set (default prefix semaphore:segment:)
valkey-cli -h valkey.internal -p 6379 --tls --askpass \
  SADD 'semaphore:segment:{beta-testers}' user-123

# Lookup segment using layout: keys (one key per member)
valkey-cli -h valkey.internal -p 6379 --tls --askpass \
  SET 'semaphore:segment:enterprise-accounts:acct-9' 1
```

Notice that omitting `keyPrefix` uses the default `semaphore:segment:` prefix, which matches Semaphore's data contract, so Semaffore reads segments written by the Semaphore Go SDK automatically, including the `:meta` hash version updates.

## 6. Valkey ACL permissions

When locking down Valkey users (`MULTI`/`EXEC` are in neither `@read` nor `@write`, and usage delivery markers need `GET` or they turn off and counts can be double-counted):
- **Dynamic segments**: `SMISMEMBER` (`set` layout), `EXISTS` (`keys` layout or `missingKey: unknown`), `SSCAN` (snapshots), `GET` (explicit `version:` key), optional `HMGET` (`:meta` tracking), optional `MULTI`/`EXEC` when `atomic` is unset (required when `atomic: true`), and optional `CLIENT ID`/`INFO` for snapshot consistency checks.
- **Lookup sets held in memory** (`lru.hold`, on by default): optional `SCARD` and `SSCAN`. Without them the relay logs one warning, does not hold a set with members and sends its lookups to Valkey (answers are still cached for their `ttl`). With `SCARD` alone, an empty or missing set with `missingKey: notMember` is still held, without `SSCAN`. `ACL LOG` keeps counting the refusals until you grant both or set `lru.hold: false`.
- **Usage export**: `MULTI`, `EXEC`, `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE`, `PERSIST` (when `lastUsedRetention: 0s`), plus optional `SET` and `GET` (delivery markers).
- **Connection**: `PING`, `INFO`, `CLIENT|SETINFO`, `CLIENT|SETNAME`, plus `CLUSTER SLOTS` and `ASKING` on a cluster, and `SELECT` when `db` is not `0`.
- Semaffore does not support Valkey Sentinel (`sentinel:` is refused); pass standalone or cluster endpoint addresses in `addresses`.

One Valkey connection authenticates as **one ACL user**. For least privilege, declare two separate `valkey` connections in `bootstrap.yaml` (`username: segments` and `username: usage`) with the separate users below (add `~<key>` for custom prefixes or version keys, and `+select` when using a non-zero `db`):

```text
ACL SETUSER segments on ><password> resetkeys ~semaphore:segment:* resetchannels -@all +ping +info +client|setinfo +client|setname +client|id +cluster|slots +asking +smismember +exists +sscan +scard +hmget +get +multi +exec
ACL SETUSER usage on ><password> resetkeys ~semaphore:usage:* resetchannels -@all +ping +info +client|setinfo +client|setname +cluster|slots +asking +multi +exec +hincrby +expireat +zadd +zremrangebyscore +persist +set +get
```

If you share a single connection for both segments and usage (as in the compact `audiences` example above, with `username: semaffore`), create one combined user instead:

```text
ACL SETUSER semaffore on ><password> resetkeys ~semaphore:segment:* ~semaphore:usage:* resetchannels -@all +ping +info +client|setinfo +client|setname +client|id +cluster|slots +asking +smismember +exists +sscan +scard +hmget +get +multi +exec +hincrby +expireat +zadd +zremrangebyscore +persist +set
```

On `main` and releases after `v0.3.0`, use `password: {fromFile: PATH}` to rotate a Valkey password without restarting or reloading (on `v0.3.0`, restart after changing the password) — see [Rotating a Valkey password](security.md#rotating-a-valkey-password).

## 7. Validate, upload, and start

Validate `./bucket` locally, then sync it to your S3 bucket so the `flagsets/`, `flags/`, and `segments/` prefixes match your bootstrap `prefix` settings (see [Quick start with S3](getting-started-s3.md#validate-and-upload)):

```shell
semaffore check bootstrap.yaml ./bucket
aws s3 sync ./bucket "s3://<your-bucket>/"
VALKEY_PASSWORD='<password>' SEMAPHORE_CONFIG=bootstrap.yaml semaffore
```

The `VALKEY_PASSWORD` prefix applies only to the `semaffore` process because `semaffore check` does not resolve secret references. Inspect `/readyz` and `/info` on `127.0.0.1:1032` to verify `flagSources`, `flagSets`, `segmentStores`, and `segmentBindings`.

Next: [Bootstrap file](bootstrap-config.md).
