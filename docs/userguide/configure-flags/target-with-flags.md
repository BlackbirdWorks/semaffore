# Targeting rules

Targeting rules give different users different values, for example a new feature for staff only. You write them in a flag's `targeting` list.

The first rule whose `query` matches wins. If none matches, `defaultRule` is used. A flag without `targeting` gives everyone the `defaultRule`.

Each rule picks its result with `variation`, `percentage` or `progressiveRollout`. Rules can also have a `name`, `disable: true`, and `onError` (`skip` or `match`).

## Query language

Write operators in lower case. Comparison operators, `not`, and `in` may also be upper case; `and`, `or`, and `pr` are lower case only. Group expressions with parentheses.

| Operator | Meaning |
| --- | --- |
| `eq`, `==` | equals |
| `ne`, `!=` | not equals |
| `lt`, `<` | less than |
| `gt`, `>` | greater than |
| `le`, `<=` | less than or equal |
| `ge`, `>=` | greater than or equal |
| `co` | contains |
| `sw` | starts with |
| `ew` | ends with |
| `in` | membership in a list (for example `env in ["staging", "prod"]`) |
| `pr` | attribute is present |
| `not` | negation |
| `in segment("name")` | membership in a [segment](segments.md) |

Examples:

```text
email ew "@example.com" and role eq "engineer"
anonymous ne true
version gt 0.4.0-beta.1
user.country in ["US", "CA"]
targetingKey in segment("beta-testers")
```

### Key evaluation rules

- Nested attributes use dot notation (`company.plan`).
- Semantic version strings like `0.4.0-beta.1` are compared as versions.
- Missing attributes do not match: `plan eq "pro" and org.tier eq "pro"` is false when `org` is missing.
- `not (...)` negates missing attributes too: `not (org.tier eq "free")` matches when `org` is absent. Require presence with `pr`: `org.tier pr and not (org.tier eq "free")`.
- If a parent attribute is present and not an object (for example `org: "text"`), evaluating `org.tier` errors and the rule does not match (even inside `not (...)`).

## JsonLogic rules

Start a `query` string with `{` to write [JsonLogic](https://jsonlogic.com/operations.html). The rule matches when the expression evaluates to `true`.

```yaml
beta-flag:
  variations:
    enabled: true
    disabled: false
  targeting:
    - query: '{"and": [{"==": [{"var": "country"}, "FR"]}, {"==": [{"var": "env"}, "prod"]}]}'
      variation: enabled
  defaultRule:
    variation: disabled
```

Check segment membership inside JsonLogic with `inSegment`:

```json
{"inSegment": [{"var": "targetingKey"}, "beta-testers"]}
```

## Global environment and context enrichment

Set `evaluation.environment` or `evaluation.contextEnrichment` in the bootstrap file to inject attributes into every evaluation context:

```yaml
version: 2
evaluation:
  environment: prod
  contextEnrichment:
    region: us-east-1
```

`evaluation.environment` adds the `env` attribute to every evaluation context.

## Testing dates

When `server.allowContextDateTime` is `true` (default), callers can pass `currentDateTime` as an RFC 3339 string with a time zone offset inside a nested `semaphore` (or `gofeatureflag`) object in the evaluation context to test scheduled and progressive rollouts:

```json
{"context": {"targetingKey": "user-123", "semaphore": {"currentDateTime": "2030-01-01T12:00:00Z"}}}
```

## Limits of a targeting rule

Rules are bounded at load time (and JsonLogic rules also have an evaluation budget):

| Limit | Query language | JsonLogic |
| --- | --- | --- |
| Text length | `8 MiB` | `1 MiB` |
| Nesting depth | `200` levels | `64` levels |
| Size | `100,000` tokens, `500,000` list elements | `10,000` nodes, `4x` text length |
| Attribute path depth | `32` names | — |
| `segment()` terms | `32` | `32` |
| Work per evaluation | — | `100,000` steps |
| Values created per evaluation | — | `16 MiB` |

- Rules exceeding load-time limits are refused when flags load.
- A JsonLogic rule that hits its runtime work/memory limit does not match: evaluation continues to the next rule or `defaultRule`, logs an `error` line (rate-limited to 5/s relay-wide), and increments `rules.overBudget` in `/info`.
- Rules taking `10,000+` steps or JsonLogic rules with `1,000+` nodes log a rate-limited `costly rule` warning and update `mostSteps` / `mostNodes` in `/info`.
- Put long ID lists in a [segment](segments.md) rather than inline `in [...]` lists.

Next: [Rollouts](rollouts.md).
