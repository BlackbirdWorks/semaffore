# S3 flags and Valkey segments

This is the usual production setup. Flags and segment definitions are files in **S3**. **Valkey** holds large or fast-changing audience lists and counts how often each flag is used.

Use it when you want to change who is in an audience without editing a file. You turn it on with an `s3` and a `valkey` connection in the bootstrap file; segments and usage counts are off until you configure them.

```mermaid
flowchart TB
  S3["S3 bucket<br/>flagsets/, flags/, segments/"] --> Relay["Semaffore relay"]
  App["Application<br/>OpenFeature SDK"] -->|OFREP| Relay
  Relay <-->|lookup, snapshot, usage| Valkey["Valkey"]
  Writer["Control plane<br/>Semaphore Go SDK"] -->|write segments, read usage| Valkey
```

::: tip Native SDK availability
To change segment members and read usage counts from your own code, the **only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)**. **A Rust SDK will be added later.** See [Writing segments & SDK](../configure-flags/segments-sdk.md) and [Flag usage & collector](../tracking/usage-and-collector.md).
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
Semaffore uses the `breaker` sub-object (`enabled`, `failures`, `cooldown`) under `segments.resolver.default`, and flat keys (`breakerFailures`, `breakerCooldown`, `noBreaker`) are refused.
:::

The Valkey server certificate must not be marked as a CA, whether it is self-signed or signed by a CA: make it with `basicConstraints=critical,CA:FALSE`, else the connection check fails with `tls`. `openssl req -x509` marks a self-signed certificate as a CA unless you add `-addext basicConstraints=critical,CA:FALSE`.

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

In production (or whenever updating a segment that already has `:meta` snapshot metadata written by the SDK), use the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore) (see [Writing segments & SDK](../configure-flags/segments-sdk.md)). Running `SADD` directly on an already-versioned snapshot segment leaves `:meta` unchanged, so Semaffore does not notice the change and keeps serving the old members.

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
- **Dynamic segments**: `SMISMEMBER` (`set` layout), `EXISTS` (`keys` layout or `missingKey: unknown`), `SSCAN` (snapshots), `GET` (explicit `version:` key), optional `HMGET` (`:meta` tracking), optional `MULTI`/`EXEC` when `atomic` is unset (required when `atomic: true`), and, recommended for snapshot segments and held lookup sets, `INFO` or `CLIENT ID` (see below, also for where `INFO` needs `MULTI`/`EXEC`).
- **Lookup sets held in memory** (`lru.hold`, on by default): optional `SCARD` and `SSCAN`. Without `SCARD` or `SSCAN` the relay logs one warning, does not hold such a set and sends its lookups to Valkey (answers are still cached for their `ttl`). With `SCARD` alone, an empty or missing set with `missingKey: notMember` is still held, without `SSCAN`. `ACL LOG` keeps counting the refusals until you grant both or set `lru.hold: false`.
- **Usage export**: `MULTI`, `EXEC`, `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE`, `PERSIST` (when `lastUsedRetention: 0s`), plus optional `SET` and `GET` (delivery markers).
- **Connection**: `PING`, `INFO`, `CLIENT|SETINFO`, `CLIENT|SETNAME`, plus `CLUSTER SLOTS` and `ASKING` on a cluster, and `SELECT` when `db` is not `0`.
- Semaffore does not support Valkey Sentinel (`sentinel:` is refused); pass standalone or cluster endpoint addresses in `addresses`.

`INFO` (`+info`) or `CLIENT ID` (`+client|id`) is recommended for snapshot segments and held lookup sets, and not required. The relay reads a large set in several pages. `INFO` tells which server answered each page, so grant `INFO` to be certain that every page came from one server: if another server answers during a read, the read starts again. `CLIENT ID` tells only that the connection changed (the read starts again then too); two servers can give the same connection id. A user that is refused both reads large sets all the same, but the relay cannot tell whether every page came from one server. It says so in one warning for the connection: `the relay cannot tell whether every page of a large set came from one server`. On a cluster with replica reads, and on a cluster whose `CLUSTER SLOTS` names no host for a node, `CLIENT ID` does not help: the relay sends `INFO` in a transaction there, whatever `atomic` says, so grant `INFO`, `MULTI` and `EXEC`. Restart the relay after you grant the commands.

One Valkey connection authenticates as **one ACL user**. For least privilege, declare two separate `valkey` connections in `bootstrap.yaml` (`username: segments` and `username: usage`) with the separate users below (add `~<key>` for custom prefixes or version keys, and `+select` when using a non-zero `db`):

```text
ACL SETUSER segments on ><password> resetkeys ~semaphore:segment:* resetchannels -@all +ping +info +client|setinfo +client|setname +client|id +cluster|slots +asking +smismember +exists +sscan +scard +hmget +get +multi +exec
ACL SETUSER usage on ><password> resetkeys ~semaphore:usage:* resetchannels -@all +ping +info +client|setinfo +client|setname +cluster|slots +asking +multi +exec +hincrby +expireat +zadd +zremrangebyscore +persist +set +get
```

If you share a single connection for both segments and usage (as in the compact `audiences` example above, with `username: semaffore`), create one combined user instead:

```text
ACL SETUSER semaffore on ><password> resetkeys ~semaphore:segment:* ~semaphore:usage:* resetchannels -@all +ping +info +client|setinfo +client|setname +client|id +cluster|slots +asking +smismember +exists +sscan +scard +hmget +get +multi +exec +hincrby +expireat +zadd +zremrangebyscore +persist +set
```

Give the password as a `fromFile` reference to rotate a Valkey password without restarting or reloading — see [Rotating a Valkey password](security.md#rotating-a-valkey-password).

## 7. Validate, upload, and start

Validate `./bucket` locally, then sync it to your S3 bucket so the `flagsets/`, `flags/`, and `segments/` prefixes match your bootstrap `prefix` settings (see [Quick start with S3](getting-started-s3.md#validate-and-upload)):

```shell
semaffore check bootstrap.yaml ./bucket
aws s3 sync ./bucket "s3://<your-bucket>/"
read -rs VALKEY_PASSWORD && export VALKEY_PASSWORD
SEMAPHORE_CONFIG=bootstrap.yaml semaffore
unset VALKEY_PASSWORD
```

`read -rs` reads the Valkey password without showing it; `semaffore check` does not need it because it does not resolve secret references. Inspect `/readyz` and `/info` on `127.0.0.1:1032` to verify `flagSources`, `flagSets`, `segmentStores`, and `segmentBindings`.

Next: [Bootstrap file](bootstrap-config.md).
