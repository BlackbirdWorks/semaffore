# OFREP & client caching

OFREP is the OpenFeature standard for asking a server for flag values over HTTP. Your application uses a standard OpenFeature library, and the relay decides each flag.

It is always on. Give the library the relay's address and an API key (no key for public flag sets).

| Setting | Value |
| --- | --- |
| Base URL | The API listener address, for example `http://127.0.0.1:1031` (see [Endpoints](../relay-proxy/endpoints.md)). |
| API key | Flag set key sent via `X-API-Key: <your-api-key>` or `Authorization: Bearer <your-api-key>`. Omit for `public: true` flag sets. |

::: info Standard OpenFeature SDKs vs. native SDK
Any OpenFeature OFREP SDK evaluates flags against Semaffore. If you also need a **native SDK** to write dynamic Valkey segments or read Valkey usage counts, **the only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)** — **a Rust SDK will be added later**.
:::

## Evaluate one flag

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'X-API-Key: <your-api-key>' \
  -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-123"}}'
```

```json
{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

## Evaluate all flags (bulk)

```shell
curl -si -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags \
  -H 'X-API-Key: <your-api-key>' \
  -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-123"}}'
```

```text
HTTP/1.1 200 OK
Etag: "266-<hash>"

{"flags":[{"key":"banner-text","value":"Sale","reason":"STATIC","variant":"short"},{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled"}],"eventStreams":[{"type":"sse","url":"http://127.0.0.1:1031/stream/v1/sse/flag/change?apiKey=<your-api-key>"}]}
```

`eventStreams` appears only when `server.streams.sse.enabled: true` and `server.streams.sse.publicUrl` are configured (SSE is off by default). Treat its URL as a secret because it includes the caller's API key.

## Evaluation `reason` values

| `reason` | Meaning |
| --- | --- |
| `STATIC` | Flag has no targeting rules and `defaultRule` returns a fixed variation. |
| `TARGETING_MATCH` | A targeting rule matched, or rules existed and none matched so `defaultRule` returned a fixed variation (marked with `metadata.semaphore_defaultRule: true` unless `evaluation.disableSemaphoreMetadata: true`). |
| `SPLIT` | A percentage or progressive rollout selected the variation. |
| `DISABLED` | The flag is disabled: no `value`, variant `SdkDefault`. |
| `UNKNOWN` | Reason could not be determined. |

## Error responses

| Status | `errorCode` | Cause |
| --- | --- | --- |
| `400` | `INVALID_CONTEXT` | Invalid JSON, missing `Content-Type: application/json`, body over `maxBodySize` (default `64 KiB`; raise `server.evaluation.maxBodySize` if needed), or nesting deeper than ~125 levels. |
| `400` | `TARGETING_KEY_MISSING` | Percentage/progressive rollout missing `targetingKey`, or (when `bucketingKey` is set) missing/empty at the configured attribute path (no fallback to `targetingKey`). In bulk calls, returned per flag inside HTTP `200`. |
| `401` | none (`message` body) | Missing key, unknown key, or admin key sent to a keyed flag set. |
| `404` | `FLAG_NOT_FOUND` | Flag does not exist in the caller's flag set (single evaluation). |
| `304` | none | Bulk call where `If-None-Match` matched the computed `ETag`. |

## Client caching with `ETag` and change streams

1. Save the `ETag` returned by `POST /ofrep/v1/evaluate/flags`.
2. Send `If-None-Match: "<etag>"` on the next bulk call (supports a single tag, a comma-separated list, or `*`).
3. If evaluations for that context did not change, Semaffore responds `304 Not Modified` with no body.
4. Enable the SSE stream (`server.streams.sse.enabled: true`) and combine `ETag` caching with `GET /stream/v1/sse/flag/change` so clients refetch promptly when flags change instead of polling aggressively. See [Change streams](../relay-proxy/streams.md).

You can also pass `flagConfigEtag` or `flagConfigLastModified` as query parameters on bulk calls to ask Semaffore to check its flag sources if it appears behind another replica (throttled by `server.configSync.minInterval`).

Next: [OpenFeature SDKs](sdks.md).
