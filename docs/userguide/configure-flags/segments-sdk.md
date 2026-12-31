# Writing segments & SDK

Semaffore reads segment members from Valkey but never writes them. This page shows how to put members there from your own code, so that an audience changes without editing files.

You need it if you use `snapshot` or `lookup` [segments](segments.md). Members written by the Semaphore Go SDK are picked up automatically, with nothing to turn on.

::: warning Only native SDK today: Go (in Semaphore)
If you want a **native SDK** to manage dynamic Valkey segments (atomic swaps, advisory locks, batched writes, and `:meta` version updates) or read Valkey usage counts, **the only SDK available today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)** (`github.com/blackbirdworks/semaphore/sdk/v1`).

**A Rust SDK will be added later.** For evaluating flags inside applications in any language, use standard OpenFeature SDKs over OFREP — see [OFREP & client caching](../openfeature/ofrep.md) and [OpenFeature SDKs](../openfeature/sdks.md).
:::

Semaffore and Semaphore use the same data layout in Valkey.

## Write segments with the Semaphore Go SDK

Install the Semaphore module (tested with `v1.17.0`) and `valkey-go`:

```shell
go get github.com/blackbirdworks/semaphore@v1.17.0 github.com/valkey-io/valkey-go@v1.0.81
```

Example writing both a `set` snapshot segment and a `keys` lookup segment:

```go
package main

import (
	"context"
	"log"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	segmentstore "github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

func main() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{"127.0.0.1:6379"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	store, err := segmentstore.New(client)
	if err != nil {
		log.Fatal(err)
	}

	writer, err := segments.New(store, []segments.Definition{
		{Name: "beta-testers", Mode: segments.ModeSnapshot, Layout: segments.LayoutSet},
		{Name: "enterprise-accounts", Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
	}, segments.WithNormalize(segments.NormalizeTrimLower))
	if err != nil {
		log.Fatal(err)
	}

	if _, err := writer.Set(ctx, "beta-testers", []string{"user-123", "user-456"}); err != nil {
		log.Fatal(err)
	}
	if _, err := writer.Add(ctx, "enterprise-accounts", []string{"acct-9"}); err != nil {
		log.Fatal(err)
	}
}
```

Each call that modifies membership increments `version` in the `:meta` hash (`semaphore:segment:{<name>}:meta`). Semaffore reads `:meta` on its metadata interval (default `5s`), refreshes snapshots or invalidates lookup caches automatically, and warns once if a writer setting (`layout`, `mode`, `normalize`, `maxIdBytes`) disagrees with the relay's YAML definition. The writer's normalization must match the relay's `segments.resolver.default.normalize` setting (for example `segments.WithNormalize(segments.NormalizeTrimLower)` when the relay uses `normalize: trimLower`).

For full Go SDK documentation (locks, streamed imports, `Remove`, `Bump`, and batching options), see the [Semaphore segment SDK docs](https://semaphore.blackbirdworks.dev/configure-flags/segments-sdk).

## Quick local testing with `valkey-cli`

When experimenting locally without the Go SDK, you can populate segments directly using `valkey-cli`:

```shell
# layout: set (snapshot or lookup); here mode: snapshot
valkey-cli SADD 'semaphore:segment:{beta-testers}' user-123 user-456
valkey-cli HSET 'semaphore:segment:{beta-testers}:meta' format 1 version 1 updatedAt 2026-01-01T00:00:00Z layout set mode snapshot

# layout: keys (lookup only)
valkey-cli SET 'semaphore:segment:enterprise-accounts:acct-9' 1
valkey-cli HSET 'semaphore:segment:{enterprise-accounts}:meta' format 1 version 1 updatedAt 2026-01-01T00:00:00Z layout keys mode lookup
```

A `:meta` hash needs all of `version` (a whole number), `updatedAt` (a time such as `2026-01-01T00:00:00Z`), `layout` and `mode`; `format` may be left out. Write `layout` and `mode` as the segment definition has them (for a `set` segment in `lookup` mode: `layout set mode lookup`). On a cluster add `-c` to `valkey-cli`.

When you change members by hand, bump `version` in `:meta` so Semaffore refreshes snapshots or drops cached lookup answers within one metadata interval instead of waiting for LRU TTL expiration:

```shell
valkey-cli HINCRBY 'semaphore:segment:{beta-testers}:meta' version 1
```

A hash that lacks a field, or has a value that cannot be read, is ignored: the relay logs one `WARN` that names what is wrong (`fault="missing updatedAt, layout, mode"`) and `/info` shows it as `metadataError` on the segment. `/info` is served only by an ops listener (`role: ops` under `server.listeners`, see [Probes and observability](../relay-proxy/probes-and-observability.md)), here on port `1032`:

```shell
curl -s http://localhost:1032/info | jq '.config.flagSets[].segments.dynamicStates'
```

## Upcoming Rust SDK

A native Rust SDK for managing segments and reading usage counts (matching the Semaphore Go SDK contract) will be added later. Until then, use the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore) for control-plane writes and any OpenFeature OFREP client for flag evaluation.

Next: [OFREP & client caching](../openfeature/ofrep.md).
