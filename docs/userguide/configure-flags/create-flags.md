# Flag format

A flag is a named switch or value that your application asks for, so you can change behaviour without deploying code. You write flags in YAML files, in an S3 bucket or a local directory.

One file can hold one flag or many; each top-level key is a flag name. There is nothing to turn on: the relay serves the files that your bootstrap file or flag set files list.

```yaml
new-checkout:
  variations:
    enabled: true
    disabled: false
  targeting:
    - name: internal-staff
      query: email ew "@example.com"
      variation: enabled
  defaultRule:
    variation: disabled
  trackEvents: true
  version: "1.0.0"
  metadata:
    team: checkout
    description: Enables the redesigned checkout flow
```

## Fields of a flag

| Field | Type | Description |
| --- | --- | --- |
| `variations` | map | Required. Maps variation names to their returned values. |
| `defaultRule` | rule | Required. Evaluated when no targeting rule matches. |
| `targeting` | list of rules | Optional ordered targeting rules. The first matching rule wins. |
| `bucketingKey` | string | Optional context attribute used instead of `targetingKey` for percentage/progressive rollouts. |
| `experimentation` | object | Optional `{start, end}` UTC window during which the flag is served; outside the window it returns `DISABLED` with no value (variant `SdkDefault`), and `defaultRule` does not run. Missing-key checks run first (see [Rollouts](rollouts.md#experimentation-windows)). |
| `scheduledRollout` | list of steps | Optional dated changes applied automatically without editing the file. |
| `trackEvents` | bool | Optional flag usage tracking override (used with the Valkey usage exporter). |
| `disable` | bool | When `true`, returns `DISABLED` with no value and variant `SdkDefault`. Missing-key checks still run first (a missing/non-string `bucketingKey`, or an empty `targetingKey` on a flag that uses percentage/progressive rollouts, returns `TARGETING_KEY_MISSING`). |
| `version` | string | Optional version label returned in metadata/tracking. |
| `metadata` | map | Optional free-form metadata returned with evaluations. |
| `spanAttributes` | object | Optional `{requestHeaders, flagMetadata}` added to this flag's OpenTelemetry trace spans. |
| `converter` | string | Accepted for schema compatibility; not applied by the relay. |

## Variation types

All variations of a flag should share the same type matching what your SDK requests:

- Boolean (`true`, `false`)
- String (`"alpha"`, `"beta"`)
- Integer or floating-point number (`1`, `42`, `1.5`)
- JSON object or array (`{theme: "rust", limit: 10}`, `[1, 2, 3]`)

```yaml
banner-message:
  variations:
    short: "New release"
    long: "New release available today"
    none: ""
  defaultRule:
    variation: none
```

## Dates and UTC

Dates without a time zone offset are always treated as **UTC**. For example, `2030-01-01T12:00:00` means `2030-01-01T12:00:00Z`. Always write explicit `Z` offsets in team files so intent is unambiguous.

## `spanAttributes` on a flag

A flag can opt additional request headers or metadata keys into its single-flag OpenTelemetry evaluation span:

```yaml
new-checkout:
  variations: {on: true, off: false}
  defaultRule: {variation: off}
  spanAttributes:
    requestHeaders:
      - x-tenant-tier
    flagMetadata:
      - team
```

A built-in credential header (`Authorization`, `Cookie`, `X-API-Key`, and the rest of the built-in 16-header blocklist) in flag-level `spanAttributes` causes the flag file to fail validation. Any header listed in `observability.tracing.spanAttributes.refusedHeaders` causes the loader to exclude that flag and log an error. `spanAttributes` cannot be changed inside a `scheduledRollout` step.

## Unknown keys and validation

Flag files are forward compatible: unknown keys are logged as warnings rather than rejecting the file. Run `semaffore check bootstrap.yaml ./bucket` to inspect warnings and catch typos before deploying. A warning gives the [line of an unknown key, not its name](../tooling/check.md#keys-and-names-that-are-not-shown).

Next: [Targeting rules](target-with-flags.md).
