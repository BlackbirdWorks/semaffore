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
Etag: "in-<hash>"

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

The bulk call returns an `ETag`. A client that sends it back gets `304 Not Modified` while the answer is the same.

1. Save the `ETag` of `POST /ofrep/v1/evaluate/flags`, together with the context you sent.
2. Send `If-None-Match: "<etag>"` with the next bulk call for that context (one tag, a list separated by commas, or `*`).
3. On `304` keep the flags you have. On `200` replace them and save the new `ETag`.

```sh
curl -i -X POST http://localhost:1031/ofrep/v1/evaluate/flags \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  -H 'If-None-Match: "in-0123456789abcdef0123456789abcdef"' \
  -d '{"context":{"targetingKey":"user-1"}}'
```

A `304` means: the answer has not changed. Keep it until the backend changes (a flag or a segment) or your context
differs.

What makes a client read the flags again (`200`):

- an edit of a flag of the request (of any flag of the flag set, when the request asks for all of them), even one that
  does not change the answer for your context;
- a change of a static segment that the flags use;
- for a segment in Valkey (`lookup` or `snapshot`) that a flag of the request asks about, a change of whether your context
  is a member, or of the state of the store's answer (for example stale or failing), even when no value in the answer
  changes;
- any change of the context, including another order in `flagList`;
- a relay setting that changes the answer, or an upgrade of the relay.

Relay instances agree on the tag: with the same release, settings and content, any of them answers `304`, also one that
never saw your context. During a rolling update or while a change spreads, instances can differ and you get a `200`.
A request that includes a flag that a date decides (a scheduled rollout, an experimentation window) uses another tag
form: the relay evaluates it and answers `200` only when the response body differs, so the list above does not apply to it.

To refetch when flags change instead of polling often, turn on the SSE stream (`server.streams.sse.enabled: true`) and
listen on `GET /stream/v1/sse/flag/change`. See [Change streams](../relay-proxy/streams.md).
