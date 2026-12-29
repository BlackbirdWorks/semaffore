# OpenFeature SDKs

Applications read flags through [OpenFeature](https://openfeature.dev), an open standard with libraries for most languages. Any OpenFeature OFREP provider works with Semaffore.

This page has setup code for Go, JavaScript, Python, Java and .NET, using the package versions tested with Semaffore. Nothing needs turning on in the relay for this.

::: tip Native SDK vs. OpenFeature SDKs
The SDKs on this page are **OpenFeature evaluation clients**. For a **native control-plane SDK** (writing dynamic Valkey segments and reading Valkey usage counts), **the only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)**. **A Rust SDK will be added later.**
:::

## Tested compatibility matrix

| Language | Mode | Tested packages |
| --- | --- | --- |
| **Go** | OFREP (single) | `go-sdk v1.20.1`, `providers/ofrep v0.1.7` |
| **Go** | GO Feature Flag (remote & in-process) | `providers/go-feature-flag v1.3.0` |
| **JavaScript (server)** | OFREP (single) | `@openfeature/server-sdk 1.23.0`, `@openfeature/ofrep-provider 0.2.5` |
| **JavaScript (web)** | OFREP (bulk + SSE) | `@openfeature/web-sdk 1.10.0`, `@openfeature/ofrep-web-provider 0.4.3` |
| **JavaScript (server)** | GO Feature Flag (remote & in-process) | `@openfeature/go-feature-flag-provider 2.3.1` |
| **Python** | OFREP (single) | `openfeature-sdk 0.11.0`, `openfeature-provider-ofrep 0.3.0` |
| **Java** | OFREP (single) & GOFF (remote & in-process) | `dev.openfeature:sdk 1.23.0`, `ofrep 0.0.2`, `go-feature-flag 2.3.0` |
| **.NET** | OFREP (single) | `OpenFeature 2.14.2`, `OpenFeature.Providers.Ofrep 0.1.7` |

## Go (OFREP)

```shell
go get github.com/open-feature/go-sdk@v1.20.1 \
  github.com/open-feature/go-sdk-contrib/providers/ofrep@v0.1.7
```

```go
provider := ofrep.NewProvider(
    "http://localhost:1031",
    ofrep.WithHeaderProvider(func() (string, string) {
        return "X-API-Key", os.Getenv("SEMAFFORE_API_KEY")
    }),
)
if err := openfeature.SetProviderAndWait(provider); err != nil {
    panic(err)
}
client := openfeature.NewClient("checkout")
evalCtx := openfeature.NewEvaluationContext("user-123", map[string]any{"plan": "pro"})
enabled, _ := client.BooleanValue(context.Background(), "new-checkout", false, evalCtx)
```

Omit `WithHeaderProvider` when calling a `public: true` flag set.

## JavaScript / TypeScript (server, OFREP)

```shell
npm install @openfeature/server-sdk@1.23.0 @openfeature/ofrep-provider@0.2.5
```

```js
import { OpenFeature } from '@openfeature/server-sdk';
import { OFREPProvider } from '@openfeature/ofrep-provider';

await OpenFeature.setProviderAndWait(
  new OFREPProvider({
    baseUrl: 'http://localhost:1031',
    headers: [['X-API-Key', process.env.SEMAFFORE_API_KEY]],
  }),
);
const client = OpenFeature.getClient('checkout');
const enabled = await client.getBooleanValue('new-checkout', false, {
  targetingKey: 'user-123',
  plan: 'pro',
});
```

## JavaScript / TypeScript (browser, OFREP web)

```shell
npm install @openfeature/web-sdk@1.10.0 @openfeature/ofrep-web-provider@0.4.3
```

```js
import { OpenFeature } from '@openfeature/web-sdk';
import { OFREPWebProvider } from '@openfeature/ofrep-web-provider';

await OpenFeature.setProviderAndWait(
  new OFREPWebProvider({
    baseUrl: 'http://localhost:1031',
    // Browser apps should use a `public: true` flag set (no key). Every flag set API key
    // grants access to all client routes of its set, including in-process rules when enabled.
  }),
);
const client = OpenFeature.getClient('banner');
const enabled = client.getBooleanValue('new-banner', false);
```

When `server.streams.sse.enabled: true` and `server.streams.sse.publicUrl` are set, the web provider automatically subscribes to `GET /stream/v1/sse/flag/change` to refresh cached evaluations without polling.

## Python (OFREP)

```shell
pip install openfeature-sdk==0.11.0 openfeature-provider-ofrep==0.3.0
```

```python
import os
from openfeature import api
from openfeature.contrib.provider.ofrep import OFREPProvider
from openfeature.evaluation_context import EvaluationContext

api.set_provider_and_wait(
    OFREPProvider(
        "http://localhost:1031",
        headers_factory=lambda: {"X-API-Key": os.environ["SEMAFFORE_API_KEY"]},
    )
)
client = api.get_client("checkout")
enabled = client.get_boolean_value(
    "new-checkout",
    False,
    EvaluationContext(targeting_key="user-123", attributes={"plan": "pro"}),
)
```

## Java (OFREP)

Add `dev.openfeature:sdk:1.23.0` and `dev.openfeature.contrib.providers:ofrep:0.0.2` (with Guava for `ImmutableMap`/`ImmutableList`) to your Maven/Gradle build:

```java
OfrepProviderOptions options = OfrepProviderOptions.builder()
    .baseUrl("http://localhost:1031")
    .headers(ImmutableMap.of("X-API-Key", ImmutableList.of(System.getenv("SEMAFFORE_API_KEY"))))
    .build();
OpenFeatureAPI.getInstance().setProviderAndWait(OfrepProvider.constructProvider(options));
Client client = OpenFeatureAPI.getInstance().getClient("checkout");
EvaluationContext ctx = new ImmutableContext("user-123", Map.of("plan", new Value("pro")));
boolean enabled = client.getBooleanValue("new-checkout", false, ctx);
```

## .NET (OFREP)

```shell
dotnet add package OpenFeature --version 2.14.2
dotnet add package OpenFeature.Providers.Ofrep --version 0.1.7
```

```csharp
using OpenFeature;
using OpenFeature.Model;
using OpenFeature.Providers.Ofrep;
using OpenFeature.Providers.Ofrep.Configuration;

var options = new OfrepOptions("http://localhost:1031")
{
    Headers = new Dictionary<string, string> { ["X-API-Key"] = Environment.GetEnvironmentVariable("SEMAFFORE_API_KEY")! }
};
await Api.Instance.SetProviderAsync(new OfrepProvider(options));
var client = Api.Instance.GetClient("checkout");
var ctx = EvaluationContext.Builder().SetTargetingKey("user-123").Set("plan", "pro").Build();
bool enabled = await client.GetBooleanValueAsync("new-checkout", false, ctx);
```

## In-process GO Feature Flag providers

Go, JavaScript (server), Java, and .NET GO Feature Flag providers can poll `GET /v1/flag/change` and `POST /v1/flag/configuration` when `server.inProcessEvaluation.enabled: true`. See [In-process evaluation](../relay-proxy/in-process-evaluation.md) for segment inlining limits.

Note: The GO Feature Flag **JavaScript web** provider does **not** work with Semaffore because it calls `/v1/allflags`, which Semaffore does not serve. Use `@openfeature/ofrep-web-provider` in browsers instead.

For other languages, pick any OFREP provider from the [OpenFeature ecosystem](https://openfeature.dev/ecosystem).

Next: [Flag usage & collector](../tracking/usage-and-collector.md).
