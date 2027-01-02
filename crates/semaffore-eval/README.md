# semaffore-eval

Single-flag evaluation engine, deterministic bucketing, scheduled rollout merging, and flag-file validation.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-rules`, `serde_json`.
- **Depended on by**: `semaffore-core`, `semaffore-http`, `semaffore-otel`, `semaffore`.
- **Excludes**: HTTP transport, flag loading, segment stores, caching, async runtime. Evaluation time is injected through the UTC `Clock` trait, and segment answers come through `SegmentLookup`.

## Architecture diagram

```mermaid
flowchart TB
  Input["PreparedFlag + Context + Clock + SegmentLookup"] --> Stage["schedule.rs (select active stage in UTC)"]
  Stage --> KeyCheck["Key check (bucketingKey or rollout targetingKey)"]
  KeyCheck -->|"missing / empty"| Missing["ErrorCode::TargetingKeyMissing"]
  KeyCheck -->|"ok"| Gate{"disable or outside experimentation?"}
  Gate -->|"yes"| Disabled["Reason::Disabled (variant SdkDefault)"]
  Gate -->|"no"| Rules["targeting rules (semaffore-rules)"]
  Rules -->|"first match"| Outcome["Outcome (key, value, reason, variant, metadata)"]
  Rules -->|"no match"| Default["defaultRule (static, percentage, or progressive bucket.rs)"]
  Default --> Outcome
```

## Architecture decisions & module map

- **Compile-once `PreparedFlag`**: pre-compiles targeting queries and JSON Logic trees and stores variation JSON values in a flat slice ordered by `Variations::position` — avoiding a duplicate `BTreeMap` of variation names inside every prepared flag.
- **Explicit stage & check order**: scheduled rollout steps merge chronologically in UTC (`schedule.rs`). Inside `engine.rs`, missing-key checks (`bucketingKey` missing/non-string on any flag, or empty `targetingKey` on a flag requiring bucketing) run **before** `disable` and `experimentation` window checks.
- **Deterministic rollout bucketing**: `bucket.rs` hashes the bucketing key with the flag key so identical users land in the same bucket while weights remain unchanged; progressive rollouts interpolate linearly across UTC `[initial.date, end.date]`.
- **Injectable UTC time**: `Clock` ensures evaluation time and schedule transitions are deterministic in tests without sleeps or global clocks.
- **Multi-fault validation**: `every_flag_fault` collects multiple flag-file faults in one pass for `semaffore check`, rather than stopping at the first error.
- **Cost & failure signals**: returns `RuleCost` / `RuleFailure` using `COSTLY_STEPS` (10,000) and `COSTLY_NODES` (1,000) so `semaffore-core` and `/info` can surface expensive or failing rules.

| Module | Responsibility |
| --- | --- |
| `src/engine.rs` | `evaluate`, `evaluate_folding`, `Clock`, `Context`, `Outcome`, `Reason`, `ErrorCode`, `RuleCost`, `RuleFailure` |
| `src/prepared.rs` | `PreparedFlag` compilation and flat variation value storage |
| `src/bucket.rs` | Deterministic percentage and progressive rollout bucketing |
| `src/schedule.rs` | Chronological UTC `scheduledRollout` step merging and validation |
| `src/queries.rs` | Extracting segment names and query metadata (`Queries`) from compiled flags |
| `src/validate.rs` | `validate_flag_file`, `every_flag_fault`, `FlagFinding`, `FindingKind` |

## Differences from Semaphore

- Holds a progressive rollout between its two percentages. Semaphore bounds it to `0..=100` only, so float rounding can take it past the end percentage just before the end date.
- Records `RuleCost` / `RuleFailure` (`COSTLY_STEPS`, `COSTLY_NODES`) for `/info` and OpenTelemetry metrics.
- Stores prepared variation values in a flat slice rather than a second map of variation names.
- Rejects flag-level `spanAttributes.requestHeaders` entries that appear in the built-in 16-header credential blocklist during flag validation.

## Testing & links

- Integration & fuzz tests: `tests/engine/` (`context.rs`, `engine.rs`, `flag_matrix.rs`, `golden.rs`), `tests/bucket.rs`, `tests/metadata.rs`, `tests/prepared.rs`, `tests/queries.rs`, `tests/schedule.rs`, `tests/validate.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
