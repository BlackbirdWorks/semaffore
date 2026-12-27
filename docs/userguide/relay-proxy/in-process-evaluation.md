# In-process evaluation

An in-process GO Feature Flag provider fetches the flag configuration from the relay and evaluates flags locally in its own process. It polls `GET /v1/flag/change`, reads `POST /v1/flag/configuration`, and reports to `POST /v1/data/collector`. On `main` and releases after `v0.3.0`, all three routes are **off by default** (`404`); `server.inProcessEvaluation: true` (or `{enabled: true}`) turns them on.

## How segment inlining works

An in-process provider cannot call a Valkey segment store. Semaffore therefore writes the members of static YAML segments and loaded snapshot segments directly into the flag's rules, **only for flag sets protected by an API key**.

A flag is served **switched off** (with the reason in its `semaphore_in_process_refused` metadata) when:

- it uses a `lookup` segment,
- it uses a `snapshot` segment that has an `onError` other than `notMember`, normalizes IDs (`trimLower`), is not loaded yet, or contains an ID longer than `segments.resolver.maxIdBytes`,
- a static segment contains a member with control/format/line-separator characters, quotes, backslashes, or a numeric-looking spelling such as `"42"`,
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

When a snapshot segment's membership changes, the configuration tag updates and the [change streams](streams.md) notify connected clients. A WebSocket message carries the updated flag definitions.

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

See [OpenFeature SDKs](../openfeature/sdks.md#in-process-go-feature-flag-providers) for which providers are tested (the JavaScript web provider is not supported); per-provider behavioral differences between in-process and remote evaluation are tracked in `provider_tests/` in the repository.
