# In-process evaluation

In-process evaluation lets an application download the flag rules and decide flags itself, without a network call per flag. The relay serves the rules. It also accepts the usage events the application sends back, checks them and then discards them.

Use it when an application checks flags very often and uses a GO Feature Flag provider. It is off by default; turn it on with `server.inProcessEvaluation: true`.

## How segment inlining works

The application cannot ask Valkey who is in a segment. So the relay copies the members of static and `snapshot` segments into the flag's rules, **only for flag sets protected by an API key**.

A flag is served **switched off** (with the reason in its `semaphore_in_process_refused` metadata) when:

- it uses a `lookup` segment,
- it uses a `snapshot` segment that has an `onError` other than `notMember`, normalizes IDs (`trimLower`), is not loaded yet, or contains an ID longer than `segments.resolver.maxIdBytes`,
- a member of a static or `snapshot` segment is empty, looks like a number (such as `"42"`), or contains a quote, a backslash, an invisible character (such as a tab, a line break or a zero-width space) or a broken character (shown as `�`),
- a segment is used through a nested attribute (such as `user.id in segment("s")`),
- a segment is used in a JSON Logic rule,
- it uses segments inside a `public: true` flag set (segment members are never sent to keyless callers),
- it exceeds one of the size bounds below, or
- it holds an integer outside the 32-bit signed range.

Evaluate any refused flag remotely on the relay over OFREP instead.

## Size limits

| Setting under `server.inProcessEvaluation` | Default |
| --- | --- |
| `enabled` | `false` |
| `maxInlinedSegmentSize.ids` | `1000` |
| `maxInlinedSegmentSize.bytes` | `64KiB` |
| `maxInlinedFlagBytes` | `256KiB` |
| `maxInlinedFlagSetBytes` | `8MiB` |

When the members of a snapshot segment change, the [change streams](streams.md) notify connected clients. A WebSocket message carries the updated flag definitions.

::: tip Note on readiness
With `inProcessEvaluation.enabled: true`, `/readyz` waits for the first load of inlined snapshot segments (up to `startTimeout`).
:::

## Example

`relay.yaml`:

```yaml
version: 2
connections:
  files:
    type: file
    path: ./data
  audiences:
    type: valkey
    addresses:
      - "127.0.0.1:6379"
flagSets:
  sources:
    - {connection: files, prefix: flagsets/}
server:
  listeners:
    - {name: api, address: "127.0.0.1:1031"}
  inProcessEvaluation:
    enabled: true
    maxInlinedSegmentSize:
      ids: 2000
```

`data/flagsets/web.yaml` (replace `REPLACE_WITH_A_KEY` with a random key of your own):

```yaml
name: web
apiKeys:
  - REPLACE_WITH_A_KEY
flags:
  - key: flags/web.yaml
segments:
  - key: segments/web.yaml
```

`data/segments/web.yaml`:

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: staff, members: [alice, bob]}
  - {name: beta, connection: audiences, mode: snapshot}
```

`data/flags/web.yaml`:

```yaml
new-banner:
  variations: {"on": true, "off": false}
  targeting:
    - {query: 'targetingKey in segment("staff") or targetingKey in segment("beta")', variation: "on"}
  defaultRule: {variation: "off"}
```

Start Valkey on `127.0.0.1:6379` and populate `beta` before starting the relay (otherwise `new-banner` is served switched off until the snapshot loads):

```shell
valkey-cli SADD 'semaphore:segment:{beta}' carol
```

Start Semaffore:

```shell
SEMAPHORE_CONFIG=relay.yaml semaffore
```

Fetch the compiled flag configuration from another terminal:

```shell
KEY='<your key>'
curl -s -X POST -H "X-API-Key: $KEY" http://127.0.0.1:1031/v1/flag/configuration
```

See [OpenFeature SDKs](../openfeature/sdks.md#in-process-go-feature-flag-providers) for which providers are tested (the JavaScript web provider is not supported). The routes these providers call are listed in [Endpoints](endpoints.md).
