# Troubleshooting

Look up a symptom here to find its cause and fix.

Start by running `semaffore check bootstrap.yaml ./bucket` on your files. For a running relay, read `GET /info` on the ops listener (off until you configure it).

## Startup and configuration errors

| Symptom | Cause | Fix |
| --- | --- | --- |
| `no bootstrap file given: use --config or SEMAPHORE_CONFIG` | Neither is given, or the value is empty. | Start with `--config=/path/to/bootstrap.yaml` or set `SEMAPHORE_CONFIG`. |
| `invalid command line: ...`, exit status `2` | An unknown flag, a flag without its value, or an argument that is no flag. | Run `semaffore --help` for the flags. |
| Refused with `breakerFailures`, `breakerCooldown`, or `noBreaker` | Flat breaker keys used. | Replace with `segments.resolver.default.breaker` (`enabled`, `failures`, `cooldown`). |
| Refused with `sentinel` or `unixSocketPath` | Unsupported deployment feature. | Remove `sentinel` and pass endpoint addresses in `addresses`; bind TCP listeners instead of a unix socket. |
| Refused with S3 `caBundleFile` or Valkey `tls.serverName` | Unsupported TLS option. | Mount custom S3 CAs in the OS trust store; remove `tls.serverName` on Valkey. |
| `yaml: <path>: ... at line N column M` | YAML syntax or unknown strict key. | Fix that place and run `semaffore check` again: it reports every broken rule once the file reads. |
| `WARN` listing ignored keys at startup | Known Semaphore key not implemented here. | Safe to ignore if unused; remove the key if you do not need it. |
| `cacheDir` ignored with warning at startup | Directory was written by Semaphore or by an older Semaffore. | Point `cacheDir` at a new empty directory owned solely by Semaffore. |

## Readiness and flag loading

| Symptom | Cause | Fix |
| --- | --- | --- |
| `/readyz` stays `503` | Waiting for initial flag source reads or `startup: wait` / `waitForStores` Valkey connection. | Check `config.flagSources` and `config.segmentStores` in `/info` and check IAM/network reachability. |
| `connection check failed` for an S3 connection | `not_found`: wrong bucket name or region. `permission`: the identity may not list the bucket, or the access key is unknown. `auth`: the credentials were refused. | Check `bucket`, `region`, `endpoint` and the credentials. |
| `the store refuses the listing (denied): <code>: <message>` | S3 refused to list the bucket. The code and message are the ones S3 answered. | For `NoSuchBucket` or `PermanentRedirect` check `bucket` and `region`; for `AccessDenied` grant `s3:ListBucket`; for `InvalidAccessKeyId` or `SignatureDoesNotMatch` check the keys. |
| `flag source: waiting, as its store asked` | S3 throttled the relay and asked for a wait (`Retry-After`). Nothing is sent to that connection before the time in `until`; the last good flags stay served. | Nothing to do for a short wait. For repeated or long waits, raise `flagSets.pollInterval` or set `maxRequestsPerSecond` on the connection. If the wait ends after `startTimeout`, a relay that never read the source fails to start. |
| `/readyz` returns `200` with `degraded` | A flag set file is invalid, missing `apiKeys` / `public: true`, or conflicts on name/key/flag. | Inspect `config.flagSets[].problems` and `invalidCount` in `/info`. Remember `degraded` stays HTTP `200`. |
| A flag set file without API keys is not served | Flag set file omits `public: true`. | Add `public: true` explicitly to public flag set files (or assign `apiKeys`). |
| One object is refused (403), over 16 MiB (a flag set file: 1 MiB) or invalid | The relay may not read it, or cannot use it. | Fix the object; `/info` names it. Only the flag set that names it is affected: the others follow their changes, key removals included, every `pollInterval`. |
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
| `400 INVALID_CONTEXT` on deeply nested JSON | Evaluation context nested deeper than ~125 levels. | Flatten deeply nested context objects. |
| `401` when using an admin key | Admin keys never evaluate flags. | Send a client API key belonging to the flag set. |
| `warn` line `an HTTP/2 connection was ended with ENHANCE_YOUR_CALM` | A client reset more than 250 requests before the relay took them, or sent too many header frames. | For callers that gave up during a stall, give the pod more CPU. See [HTTP/2 limits](../reference/configuration.md#http2-limits). |
| `404` on `/v1/allflags`, `/metrics`, or `/ws/v1/flag/change` | Route is not served by Semaffore. | Use `/ofrep/v1/evaluate/flags`, OpenTelemetry OTLP metrics, and `/stream/v1/ws/flag/change`. |
| `503` on `POST /v1/data/collector` | Too much collector data is being read at once. | Back off/retry from the provider, or raise/tune `server.collector.maxBodySize` if memory allows. |
| `costly rule` warning or `overBudget` in `/info` | JSON Logic rule hit 100,000 steps / 16 MiB (or >= 10,000 steps / 1,000 nodes). | Simplify the rule or move large ID lists into a segment. |
| `droppedLogLines` > 0 in `/info` | Stderr consumer stalled and filled the 16,384-line queue. | Speed up log collection or lower log volume (for example `observability.logging.level: info`). |
| `403` on WebSocket from a browser | Origin is not the relay origin or listed in `server.streams.allowedOrigins`. | Add the frontend origin to `server.streams.allowedOrigins`. |

Next: [Flag format](../configure-flags/create-flags.md).
