# Troubleshooting

Start every investigation by running `semaffore check bootstrap.yaml ./bucket` (if validating configuration) and inspecting `GET /info` on the ops listener (for a running relay).

## Startup and configuration errors

| Symptom | Cause | Fix |
| --- | --- | --- |
| `no bootstrap file given: set SEMAPHORE_CONFIG` | Missing env var (or passed `--config`). | Semaffore takes no CLI config flags. Set `SEMAPHORE_CONFIG=/path/to/bootstrap.yaml`. |
| Refused with `breakerFailures`, `breakerCooldown`, or `noBreaker` | Legacy flat breaker keys used on `main` / releases after `v0.3.0`. | Replace with `segments.resolver.default.breaker` (`enabled`, `failures`, `cooldown`). On `v0.3.0`, keep the flat keys. |
| Refused with `sentinel` or `unixSocketPath` | Unsupported deployment feature. | Remove `sentinel` and pass endpoint addresses in `addresses`; bind TCP listeners instead of a unix socket. |
| Refused with S3 `caBundleFile` or Valkey `tls.serverName` | Unsupported TLS option. | Mount custom S3 CAs in the OS trust store; remove `tls.serverName` on Valkey. |
| `yaml: <path>: ... at line N column M` | YAML syntax or unknown strict key. | Run `semaffore check` to see all faults at once rather than stopping at the first. |
| `WARN` listing ignored keys at startup | Known Semaphore key not implemented here. | Safe to ignore if unused; remove the key if you do not need it. |
| `cacheDir` ignored with warning at startup | Directory was written by Semaphore or an older Semaffore format. | Point `cacheDir` at a new empty directory owned solely by Semaffore. |

## Readiness and flag loading

| Symptom | Cause | Fix |
| --- | --- | --- |
| `/readyz` stays `503` | Waiting for initial flag source reads or `startup: wait` / `waitForStores` Valkey connection. | Check `config.flagSources` and `config.segmentStores` in `/info` and check IAM/network reachability. |
| `/readyz` returns `200` with `degraded` | A flag set file is invalid, missing `apiKeys` / `public: true`, or conflicts on name/key/flag. | Inspect `config.flagSets[].problems` and `invalidCount` in `/info`. Remember `degraded` stays HTTP `200`. |
| Public flag set stopped serving after upgrading past `v0.2.0` | Flag set file omits `public: true`. | Add `public: true` explicitly to public flag set files (or assign `apiKeys`). |
| `slowReads` climbs in `/info` | S3 reads exceeded the per-file read bound (`pollInterval`, clamped to 5s–30s). | Check S3 latency, object sizes, and rate limits. Up to 8 slow reads may run concurrently before new reads pause. |
| Flag change not picked up after `SIGHUP` | Reload rejected or setting requires restart. | Check the error log for reload failures, plus `lastRejected` (admin-key errors) and `pendingRestart` in `/info`. |

## Segments and Valkey

| Symptom | Cause | Fix |
| --- | --- | --- |
| `refusedWhileDialing` non-zero in `/info` | Lookups arrived before Valkey finished dialing. | Set `segments.waitForStores: true` and `startup: wait` on the Valkey connection so `/readyz` waits for the first dial. |
| Lookup segment suddenly returns `onError` | Circuit breaker opened or unsupported metadata `format`. | Check `semaffore.segment.breakers` / `/info` `dynamicStates` (`formatUnsupported: true`). Only metadata format `1` is supported. |
| Duplicate segment name warning | Two files in the same flag set define the same segment name. | Semaffore keeps the first definition and skips the later one. Inspect `config.flagSets[].segments.conflicts` in `/info`. |
| Rule uses undefined segment | Segment name in `segment("...")` is missing from the flag set's segments files. | Verify the flag set file lists the segments file and matches the exact name. |

## Evaluation, collector, streams, and logs

| Symptom | Cause | Fix |
| --- | --- | --- |
| `400 INVALID_CONTEXT` on deeply nested JSON | Evaluation context nested deeper than ~125 levels. | Flatten deeply nested context objects (stack-protection limit of the JSON library). |
| `401` when using an admin key | Admin keys never evaluate flags. | Send a client API key belonging to the flag set. |
| `404` on `/v1/allflags`, `/metrics`, or `/ws/v1/flag/change` | Route is not served by Semaffore. | Use `/ofrep/v1/evaluate/flags`, OpenTelemetry OTLP metrics, and `/stream/v1/ws/flag/change`. |
| `503` on `POST /v1/data/collector` | Concurrent in-flight collector body buffers reached `maxBodySize` limits. | Back off/retry from the provider, or raise/tune `server.collector.maxBodySize` if memory allows. |
| `costly rule` warning or `overBudget` in `/info` | JSON Logic rule hit 100,000 steps / 16 MiB (or >= 10,000 steps / 1,000 nodes). | Simplify the rule or move large ID lists into a segment. |
| `droppedLogLines` > 0 in `/info` | Stderr consumer stalled and filled the 16,384-line queue. | Speed up log collection or lower log volume (for example `observability.logging.level: info`). |
| `403` on WebSocket from a browser | Origin is not the relay origin or listed in `server.streams.allowedOrigins`. | Add the frontend origin to `server.streams.allowedOrigins`. |

Next: [Flag format](../configure-flags/create-flags.md).
