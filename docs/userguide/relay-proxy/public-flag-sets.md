# Public flag sets

A flag set file must declare explicitly who may evaluate it: either `apiKeys` or `public: true` — **never both and never neither**.

```yaml
# Keyed flag set (recommended for backend services and private flags)
name: checkout
apiKeys:
  - "<your-api-key>"
flags:
  - key: flags/checkout.yaml
```

```yaml
# Public flag set (served to callers without an API key)
name: banner
public: true
flags:
  - key: flags/banner.yaml
```

## Validation rules

- Every entry in `apiKeys` must be a non-empty YAML string. Quote keys that look like numbers, booleans, or dates (for example `"12345"` or `"true"`).
- `public` must be a YAML boolean (`true` or `false`).
- A flag set file with neither `apiKeys` nor `public: true`, or with both, is **refused**: the flag set is not served (not even from the previous snapshot or `cacheDir`), `/readyz` reports `degraded` (still HTTP `200`), `/info` increments `invalidCount`, and an `error` line names the file.
- At startup and whenever what is served changes, Semaffore writes a `warn` line naming each public flag set.

## Bootstrap `flags:` block difference

The optional `flags:` block inside the bootstrap file itself (flag set `default`) is **not** a flag set file: if you omit `apiKeys` there, it remains public automatically.

## What keyless callers can access

- Only flags belonging to a public flag set.
- If a flag in a public flag set uses segments, Semaffore **never** inlines those segment members into `POST /v1/flag/configuration` responses — the flag is served switched off with `semaphore_in_process_refused` metadata so member lists are never leaked to anonymous callers.
- When change streams are enabled, anonymous SSE/WebSocket streams are capped separately via `server.streams.maxAnonymousConnections` (default: a quarter of `maxConnections`).

## Upgrading from `v0.2.0` or earlier

::: warning Breaking change in `v0.3.0`
Semaffore releases up to `v0.2.0` treated a keyless flag set file as public and do not recognize `public: true`. Because no keyless form is accepted by both versions, update public flag set files and the relay in one coordinated rollout:

1. Pause restarts and scale-ups of older relays.
2. Add `public: true` to every flag set file meant to be public (or assign `apiKeys`).
3. Deploy the new version across the fleet at once.
:::

During a rollback, do **not** remove `public: true` from a shared source while `>= v0.3.0` relays are still serving traffic — those relays will refuse the file on their next poll and drop the public flag set before the older relays come up. Shift traffic off the newer relays first (or isolate fleets on version-specific sources), then remove `public: true` from the source read by `<= v0.2.0` and start that version.

Next: [Security](security.md).
