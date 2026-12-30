# Rollouts

Rollouts let you release a change gradually or on a date: to a share of users, ramping over days, at set times, or only inside a time window.

Use them to limit the risk of a launch. You add them to a flag in its file; nothing is on unless you write it. Times without a time zone are **UTC**.

## Percentage rollouts

Assign weights to variations inside a targeting rule or `defaultRule`. Weights do not need to sum to `100`; each variation receives its proportional share.

```yaml
percentage-flag:
  variations:
    disabled: false
    enabled: true
  targeting:
    - query: admin eq true
      percentage:
        disabled: 50
        enabled: 50
  defaultRule:
    percentage:
      disabled: 95
      enabled: 5
```

- The same `targetingKey` (or `bucketingKey`) always lands in the same bucket while weights remain unchanged.
- Different flags hash users independently.
- Weights must be finite, non-negative, and not all zero.
- If `bucketingKey` is unset (or `""`) and `targetingKey` is missing/empty — or if `bucketingKey` is set (non-empty) and that attribute path is missing/empty (there is no fallback to `targetingKey`) — Semaffore returns `400 TARGETING_KEY_MISSING` on single-flag calls (or embeds that `errorCode` per flag inside a `200` bulk response).

## Custom bucketing (`bucketingKey`)

By default, percentage and progressive rollouts bucket on `targetingKey`. Set `bucketingKey` at the flag level to keep everyone in the same organization, account, or session on the same variation:

```yaml
org-redesign:
  bucketingKey: org.id
  variations:
    old: false
    new: true
  defaultRule:
    percentage:
      old: 80
      new: 20
```

## Progressive rollouts

Ramp linearly between two variations across a UTC date window:

```yaml
progressive-flag:
  variations:
    control: A
    treatment: B
  defaultRule:
    progressiveRollout:
      initial:
        variation: control
        date: 2030-01-01T05:00:00Z
      end:
        variation: treatment
        date: 2030-01-05T05:00:00Z
```

| Field | Required | Default | Meaning |
| --- | --- | --- | --- |
| `initial.variation` | Yes | — | Variation served before and at `initial.date`. |
| `initial.date` | Yes | — | Start timestamp (UTC). |
| `initial.percentage` | No | `0` | Share on `end.variation` at the start (`0..=100`). |
| `end.variation` | Yes | — | Variation ramped toward. |
| `end.date` | Yes | — | End timestamp (UTC); must be after `initial.date`. |
| `end.percentage` | When `initial.percentage` is set | `100` | Final share on `end.variation` (cannot be lower than `initial.percentage`; values above `100` or `0` count as `100`). |

## Scheduled rollouts

Apply flag changes automatically at future UTC timestamps:

```yaml
scheduled-flag:
  variations:
    off: false
    on: true
  defaultRule:
    name: defaultRule
    variation: off
  scheduledRollout:
    - date: 2030-04-10T00:00:00Z
      defaultRule:
        name: defaultRule
        percentage:
          off: 50
          on: 50
    - date: 2030-04-12T00:00:00Z
      defaultRule:
        name: defaultRule
        percentage:
          off: 0
          on: 100
```

- Steps merge only the fields they name; give a rule the same `name` to replace it. Because percentage weights take precedence over `variation` during evaluation, use `percentage: {off: 0, on: 100}` to finish a split rollout rather than setting only `variation`.
- Steps cannot be nested and cannot modify `spanAttributes`.
- Steps may override `trackEvents` and `version`.
- A step may provide only `initial` or only `end` of a progressive rollout; Semaffore validates the merged rollout after each step date in chronological order, and rejects flags that would be left incomplete between dates.
- Connected SSE and WebSocket change streams (when enabled) are notified when a scheduled step date passes.

## Experimentation windows

Restrict a flag to a UTC `[start, end]` window:

```yaml
holiday-banner:
  variations:
    off: false
    on: true
  defaultRule:
    variation: on
  experimentation:
    start: 2030-12-20T00:00:00Z
    end: 2030-12-27T23:59:59Z
```

Outside the experimentation window, Semaffore returns `DISABLED` with no value (variant `SdkDefault`); `defaultRule` does not run. Missing-key checks still run first, so a flag with a missing or non-string `bucketingKey` (with or without a rollout), or an empty `targetingKey` when any default rule, targeting rule, or scheduled step uses a percentage or progressive rollout, returns `TARGETING_KEY_MISSING`.

Next: [Segments](segments.md).
