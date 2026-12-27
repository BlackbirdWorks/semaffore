# Writing segments & SDK

::: warning Only native SDK today: Go (in Semaphore)
If you want a **native SDK** to manage dynamic Valkey segments (atomic swaps, advisory locks, batched writes, and `:meta` version updates) or read Valkey usage counts, **the only SDK available today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)** (`github.com/blackbirdworks/semaphore/sdk/v1`).

**A Rust SDK will be added later.** For evaluating flags inside applications in any language, use standard OpenFeature SDKs over OFREP — see [OFREP & client caching](../openfeature/ofrep.md) and [OpenFeature SDKs](../openfeature/sdks.md).
:::

Semaffore implements the exact same Valkey segment data contract as Semaphore v1.16.0, so segments written by the Semaphore Go SDK are picked up automatically by Semaffore with no extra configuration.

## Write segments with the Semaphore Go SDK

Install the Semaphore module (tested against `v1.16.0` in Semaffore's differential tests) and `valkey-go`:

```shell
go get github.com/blackbirdworks/semaphore@v1.16.0 github.com/valkey-io/valkey-go@v1.0.81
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
# layout: set (snapshot or lookup)
valkey-cli SADD 'semaphore:segment:{beta-testers}' user-123 user-456
valkey-cli HSET 'semaphore:segment:{beta-testers}:meta' format 1 version 1

# layout: keys (lookup only)
valkey-cli SET 'semaphore:segment:enterprise-accounts:acct-9' 1
valkey-cli HSET 'semaphore:segment:{enterprise-accounts}:meta' format 1 version 1
```

When you change members by hand, bump `version` in `:meta` so Semaffore refreshes snapshots or drops cached lookup answers within one metadata interval instead of waiting for LRU TTL expiration.

## Upcoming Rust SDK

A native Rust SDK for managing segments and reading usage counts (matching the Semaphore Go SDK contract) will be added later. Until then, use the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore) for control-plane writes and any OpenFeature OFREP client for flag evaluation.

Next: [OFREP & client caching](../openfeature/ofrep.md).
