# Run, reload and stop

## Starting the relay

Set `SEMAPHORE_CONFIG` to the path of your bootstrap YAML file:

```shell
SEMAPHORE_CONFIG=/etc/semaffore/bootstrap.yaml semaffore
```

The relay reads all `SEMAPHORE_*` and supported `OTEL_*` variables once at startup. Any `SEMAPHORE_*` override wins over the bootstrap file.

If `startTimeout` is reached before required initial flag sources or `startup: wait` Valkey connections come up, Semaffore exits with status `1` and writes the cause to standard error.

## Warm restarts with `cacheDir`

Set `cacheDir` (or `SEMAPHORE_CACHE_DIR`) to persist a copy of the served flag data on disk. On restart, Semaffore restores the saved copy while connecting to S3 and Valkey.

Important rules to know:

- The saved copy holds API keys; keep the directory private (`0700`).
- On `main` and releases after `v0.3.0`, a `cacheDir` written by **Semaphore** (or an older Semaffore format without source provenance) is **not** read: Semaffore leaves its files untouched (adding at most a `LOCK` file), logs one `warn`, and runs without a cache directory. Point Semaffore at an empty directory of its own.
- The other way round too: an older relay and Semaphore do not read a `cacheDir` written in this format. Before a downgrade, give the older one an empty directory of its own.
- For the bootstrap `flags` block, a saved copy is restored only when its `sources` and `segments` match the current config, and API-keyed vs. public mode matches.
- For flag set files, a saved copy is restored only under a `flagSets.sources` prefix that equals or covers the prefix it was read under.

## Live reload (`SIGHUP`)

Send `SIGHUP` to reload the bootstrap file without restarting the process:

```shell
kill -HUP "$(pidof semaffore)"
```

- Only `flagSets.sources`, the `flags` block (`flags.sources`, `flags.segments`, `flags.apiKeys`), and `auth.adminKeys` are reloaded live on `SIGHUP` (segments files, flag files, and flag set files themselves continue to reload automatically by polling). If reading or validation fails (for example a syntax error or missing `fromEnv` variable), the reload is rejected, the previous configuration stays in force, and an `error` line is logged. `/info`'s `lastRejected` and `semaffore.reloads.rejected` record admin-key errors during reload, so always check the error log for other reload failures.
- On `main` and releases after `v0.3.0`, Valkey passwords configured with `{fromFile: PATH}` rotate without a restart or `SIGHUP` (on `v0.3.0`, restart after changing the password) — see [Rotating a Valkey password](security.md#rotating-a-valkey-password).
- Changes to `version`, `connections`, `cacheDir`, `startTimeout`, `flagSets.pollInterval`, `flagSets.jitter`, `flagSets.maxObjects`, the bootstrap `segments` block, `exporters`, `evaluation`, `observability`, or any `server.*` setting (`listeners`, `unixSocketPath`, `unixSocketMode`, `shutdown`, `ops`, `evaluation`, `hideBanner`, `versionHeader`, `allowContextDateTime`, `configSync`, `streams`, `inProcessEvaluation`, `collector`) require a full process restart and appear under `pendingRestart` in `/info`.
- For the bootstrap `flags` block on `SIGHUP`:
  - Removed API keys are revoked immediately.
  - Newly added API keys only see content once the next full pass completes (and if `flags.sources` or `flags.segments` also changed, old content is never exposed to new keys).
  - Removing every API key drops the keyed flag set immediately and re-serves it publicly only after a fresh pass reads the new block.
- A `SIGHUP` that arrives while `cacheDir` is still restoring at startup is queued and applied when the restore completes.

See [Bootstrap keys & reload](../reference/bootstrap-keys.md) for which keys reload live vs. require a restart.

## Graceful shutdown

Send `SIGTERM` or `SIGINT` for an orderly stop:

1. Open change streams are closed spread across `server.shutdown.drainDelay` (WebSocket clients receive close code `1001`) so clients reconnect gradually.
2. In-flight HTTP requests finish within `server.shutdown.timeout`; remaining connections are closed at the deadline.
3. Configured usage exporters drain up to their `drainTimeout`.
4. OpenTelemetry flushes and stops (up to `3s`).
5. The process waits up to `5s` for any remaining blocking task (such as a flag file reload) before exiting.

Maximum shutdown time from the first signal, before the last log lines are written:

```text
server.shutdown.drainDelay + server.shutdown.timeout + exporter drainTimeout + 3s + 5s
```

Sending a **second** stop signal forces an immediate shutdown (cutting OpenTelemetry flushing short if it is in progress).

The last log lines wait until whatever reads standard error has taken them. After one further stop signal the wait is at most `1s` more, and the lines still queued then are lost; after a forced shutdown the wait is at most `1s`.

## Memory allocator tuning

The release binary uses `mimalloc` on Linux and logs `memory allocator` (`allocator=mimalloc`) at startup.

By default on Linux, `mimalloc` allows transparent huge pages (THP). Disabling THP reduces resident memory at rest (typically 17–33 MiB on small-to-large setups) at a modest CPU cost on very large flag sets (roughly 2–4% at 1000 flag sets):

```shell
MIMALLOC_ALLOW_THP=0 SEMAPHORE_CONFIG=/etc/semaffore/bootstrap.yaml semaffore
```

Next: [Probes, logs and telemetry](probes-and-observability.md).
