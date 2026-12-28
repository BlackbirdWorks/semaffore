# Public flag sets

A public flag set can be read without an API key. Use one for flags that a browser or mobile app needs, where a key could not be kept secret.

A flag set file is public only if it says so: each one must have either `apiKeys` or `public: true`, **never both and never neither**.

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

Next: [Security](security.md).
