# semaffore-s3

Amazon S3 (and S3-compatible) flag `Source` adapter built on the official AWS SDK (`aws-sdk-s3` and `aws-sdk-sts`).

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `aws-config`, `aws-credential-types`, `aws-runtime`, `aws-sdk-s3`, `aws-sdk-sts`, `aws-smithy-types`, `aws-types`, `tokio` (`fs`, `time`).
- **Depended on by**: `semaffore`.
- **Excludes**: Valkey, HTTP server routes, YAML parsing, and rule evaluation.

## Architecture diagram

```mermaid
flowchart LR
  Core["semaffore-core (Source + PassTrace)"] --> S3["S3Source (src/lib.rs)"]
  Creds["Credentials (chain / static / assumeRole / webIdentity)"] --> S3
  S3 --> Intercept["Telemetry interceptor (spans & http.client.request.duration)"]
  Intercept --> Sdk["aws-sdk-s3 (ListObjectsV2, HeadObject, GetObject)"]
  Sdk --> Bucket["S3 bucket / S3-compatible endpoint"]
```

## Architecture decisions & module map

- **Official AWS SDK only**: all S3 and STS interactions go through `aws-sdk-s3` / `aws-sdk-sts` with configurable `timeouts.connect` (default 10s), `timeouts.request` (default 30s), `retry.maxAttempts` (default 3), `retry.maxBackoff` (default 20s), and optional `endpoint` / `pathStyle`.
- **Four credential modes**: `chain` (default: env, web identity/IRSA, profile, container/instance roles), `static` (secret references), `assumeRole` (optional `externalId` secret reference and `stsEndpoint`), and `webIdentity`.
- **Paged listing and bounded reads**: lists with paged `ListObjectsV2`, uses `ETag` (falling back to object size) as the version stamp, and refuses objects larger than `MAX_OBJECT_BYTES` with a bounded read. Bodies are not cached inside this adapter because the loader only requests objects whose listed version changed.
- **Safe tracing via `PassTrace`**: emits one client span per operation (`S3.ListObjectsV2`, `S3.GetObject`) under the poll pass root span — never attaching bucket names, object keys, credentials, or raw SDK error text. Errors cross the port boundary as `SourceError`.

| Module | Responsibility |
| --- | --- |
| `src/lib.rs` | `S3Source`, credential providers, retry/timeout wiring, bounded reads, and `PassTrace` / HTTP duration interceptor |

## Differences from Semaphore

- S3 `caBundleFile` is refused at bootstrap validation; custom CAs come from the container/OS trust store.
- The `HeadObject` call for a named `key:` entry is bounded by the loader's read bound (5s–30s) rather than Semaphore's 60s store timeout, and falls back to reading the key directly.
- Library logs for AWS SDK crates are held at `error` by the binary's `log_filter` so STS refusals (role/external ID) never reach logs.

## Testing & links

- Integration & emulator tests: `tests/s3_source/` (`answers.rs`, `credentials.rs`, `held.rs`, `methods.rs`, `refusals.rs`, `retry_after.rs`, `spans.rs`: one table per `S3Source` method; `stats.rs`: one per `S3Stats` counter), `tests/s3_source/checksum.rs` (plus `common/mod.rs`).
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
