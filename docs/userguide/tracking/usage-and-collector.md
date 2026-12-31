# Flag usage & collector

Usage export counts how often the relay evaluates each flag and writes the counts to Valkey. Use it to find flags that are still used and, if no application evaluates in-process, candidates for deletion. Missing counts are not proof that a flag is unused: before you delete it, check `usageDropped` on `/info`, the period your counts cover (hourly counts are kept for `hourlyRetention`, daily counts for `dailyRetention`) and your application code for references to the flag. It is off until you add an exporter with `kind: valkey`.

Separately, the data collector accepts the usage events that GO Feature Flag providers send. It checks them and then discards them. It is off by default; `server.inProcessEvaluation: true` turns it on.

::: warning Only native SDK today: Go (in Semaphore)
To read Valkey flag usage counters from your control plane or reporting service, **the only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)** (`github.com/blackbirdworks/semaphore/sdk/v1/usage`). **A Rust SDK will be added later.** Semaffore does not expose an HTTP usage-read API on the ops listener.
:::

## Valkey usage exporter

Configure a `kind: valkey` exporter in `exporters:`. Every `valkey` exporter runs: two exporters that write to the same store with the same `keyPrefix` count every use twice. Exporters of the other kinds of semaphore (such as `s3`, `webhook`, `kafka`, `file`) are ignored with a startup warning.

```yaml
exporters:
  usage:
    kind: valkey
    connection: audiences
    eventType: usage
    keyPrefix: "semaphore:usage"       # default; `:v1:` is appended automatically
    flushInterval: 10s                 # default: 60s
    maxEventInMemory: 100000
    hourlyBuckets: true
    hourlyRetention: 168h
    dailyRetention: 720h
    lastUsedRetention: 0s
    drainTimeout: 10s
```

Counts are written every `flushInterval`, **60 seconds by default** (the example writes every 10 seconds).

A public flag set (one with no API keys) is counted under the flag set name `@public`.

### Valkey key layout

Semaffore appends `:v1:` to `keyPrefix` (default `semaphore:usage`; braces `{`/`}` are forbidden in `keyPrefix`). Counts are grouped per flag set with a `{tenant}` hash tag so each tenant's keys stay in one cluster slot:

| Key pattern | Type | Contents |
| --- | --- | --- |
| `<prefix>:v1:{tenant}:h:YYYY-MM-DDTHH` | Hash | Hourly count per flag key (UTC). |
| `<prefix>:v1:{tenant}:d:YYYY-MM-DD` | Hash | Daily count per flag key (UTC). |
| `<prefix>:v1:{tenant}:last` | Sorted set | Last-used Unix timestamp (seconds) per flag key. |
| `<prefix>:v1:{tenant}:m:<instance>` | String/marker | Delivery deduplication marker for one exporter instance. |
| `<prefix>:v1:retention` | String | JSON note of configured retentions (no hash tag). |

### Clocks

Each replica dates its counts with its own clock, in UTC, so keep the clocks synchronized. A use is never dated later than the flush that takes it, so a clock that was wrong for a moment does not move the uses after it. Uses of a flag that are counted between two flushes are dated by the newest of them. Counts that wait because the store cannot take them are kept apart by the hour of that date, so one later flush can send several hours, each dated by the newest use in it.

A flush that runs while the clock is ahead writes the future time it reads. `:last` keeps the newest time of a flag, so such an entry stays until the real clock passes it. Remove it by hand (add `-c` on a cluster); the next flush after a use writes it again. A replica that could not deliver a flush may keep it to send again (with `retry.onExhausted: drop` it discards it once the retries are used up), so the future time can come back if that flush gets through later; then remove it again:

```shell
valkey-cli ZREM 'semaphore:usage:v1:{tenant}:last' my-flag
```

### Notes on retries and ignored keys

- `readConnection`, `maxBytes`, `blockTimeout`, and `overflowPolicy` (other than `dropNewest`) are ignored with a startup warning.
- Track usage exporter health with OpenTelemetry metrics (`semaffore.usage.queued`, `semaffore.usage.sent`, `semaffore.usage.lost`, `semaffore.usage.dropped`), each labelled by exporter name, and `/info`.
- `/info` (on the ops listener) shows each exporter under `config.exporters`:

```shell
curl -s http://localhost:1032/info | jq '.config.exporters'
```

| Field | Meaning |
| --- | --- |
| `usageWritten` | Uses this exporter's store accepted. Left out while it is zero. |
| `usageDropped` | Uses given up for good (refused or unconfirmed writes, `onExhausted: drop`, or a full queue). |
| `lastError` | `none`, `readOnly`, `timeout`, `other` or `panic`: why the last write failed. |
| `queued` | Records waiting to be written. |

- Evaluations executed in-process by GO Feature Flag providers are **not** included in relay usage counts.

## Usage counts do not move?

Check these in order:

1. An exporter is configured: `config.exporters` on `/info` lists it.
2. You waited long enough: counts are written every 60 seconds unless you set `flushInterval`.
3. The reader uses the same Valkey, the same database, the same `keyPrefix` and the same flag set name (`@public` for a public flag set).
4. `lastError` is `none`. `readOnly` means the relay is connected to a read-only replica.

## Read usage counts with the Semaphore Go SDK

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	usagestore "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
)

func main() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress:  []string{"127.0.0.1:6379"},
		DisableCache: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	store, err := usagestore.New(client)
	if err != nil {
		log.Fatal(err)
	}

	totals, err := usage.New(store).FlagsFrom(
		ctx,
		time.Now().UTC().Add(-time.Hour),
		usage.FlagSet{Name: "checkout"},
	)
	if err != nil {
		log.Fatal(err)
	}
	for _, total := range totals {
		fmt.Printf("%s: %d\n", total.Flag.Key, total.Count)
	}
}
```

For full reader options and key-prefix settings (`usagestore.WithKeyPrefix(...)`), see the [Semaphore usage SDK documentation](https://semaphore.blackbirdworks.dev/tracking/reading-usage).

## Data collector (`POST /v1/data/collector`)

GO Feature Flag providers send batched evaluation and tracking events to `POST /v1/data/collector`. This route is **off by default** (`404`) and turns on with `server.inProcessEvaluation: true`. Because Semaffore has no event exporter yet:

- Requests are authenticated by flag set API key, decoded, and validated against `server.collector.maxBodySize` (default `16 MiB`) and `server.collector.maxEvents` (default `20000`).
- Validated events are dropped and Semaffore responds with `{"ingestedContentCount":0}`.
- With OpenTelemetry metrics enabled, `semaffore.collector.events` counts events by `outcome`.
- Concurrent read buffers are capped (`maxBodySize` per flag set, `4 * maxBodySize` globally); excess requests receive `503 Service Unavailable`. Lower `server.collector.maxBodySize` on memory-constrained pods (`16 MiB` can use significantly more memory during decoding).
- `server.collector.maxInFlightSize` is validated as in Semaphore but not applied (logged as ignored at startup).
- Events nested deeper than ~125 JSON levels return `400`.

Next: [Check files (`semaffore check`)](../tooling/check.md).
