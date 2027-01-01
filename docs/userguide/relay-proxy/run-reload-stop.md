# Run, reload and stop

This page covers starting the relay, applying setting changes without a restart, and stopping it cleanly.

Start it with `--config` or `SEMAPHORE_CONFIG` pointing at your bootstrap file. Flag files are picked up on their own. Send `SIGHUP` after you change `flags`, `flagSets.sources` or `auth.adminKeys` in the bootstrap file; other settings need a restart. An optional disk copy of the flags (`cacheDir`, off by default) helps the relay start when the store is unreachable.

## Starting the relay

Give the path of your bootstrap YAML file with `--config` or in `SEMAPHORE_CONFIG`:

```shell
semaffore --config=/etc/semaffore/bootstrap.yaml
SEMAPHORE_CONFIG=/etc/semaffore/bootstrap.yaml semaffore
```

Each flag has a variable that sets the same thing:

| Flag | Variable | What it sets |
|---|---|---|
| `--config=FILE` | `SEMAPHORE_CONFIG` | Path of the bootstrap file. |
| `--log-level=LEVEL` | `SEMAPHORE_LOG_LEVEL` | `observability.logging.level`. |
| `--log-format=FORMAT` | `SEMAPHORE_LOG_FORMAT` | `observability.logging.format`. |
| `--listen=ADDR` | `SEMAPHORE_LISTEN` | Address of the `api` listener. |
| `--ops-listen=ADDR` | `SEMAPHORE_OPS_LISTEN` | Address of the `ops` listener. |
| `--cache-dir=DIR` | `SEMAPHORE_CACHE_DIR` | `cacheDir`. |
| `-v`, `--version` | | Print the version and exit. |
| `-h`, `--help` | | Print the flags and exit; wins over `--version`. |

A flag wins over its variable, and the variable wins over the bootstrap file. Write the value of a flag that sets
something as `--flag=value` or `--flag value`; `--version` and `--help` take a boolean only as `--flag=value`. A cache
directory given as a flag or a variable must be UTF-8 text. An empty flag (`--listen=`) counts as not given, except `--cache-dir=`, which turns the cache directory
off. A flag given twice takes the last value. An unknown flag, a flag without its value and any other argument stop the
start with exit status `2`.

The relay reads all `SEMAPHORE_*` and supported `OTEL_*` variables once at startup. Any `SEMAPHORE_*` override wins over the bootstrap file.

If `startTimeout` is reached before required initial flag sources or `startup: wait` Valkey connections come up, Semaffore exits with status `1` and writes the cause to standard error.

## Warm restarts with `cacheDir`

Set `cacheDir` (or `SEMAPHORE_CACHE_DIR`) to persist a copy of the served flag data on disk. On restart, Semaffore restores the saved copy while connecting to S3 and Valkey.

Important rules to know:

- The saved copy holds API keys; keep the directory private (`0700`).
- Semaffore and Semaphore cannot read each other's `cacheDir`. Give each an empty directory of its own. If Semaffore finds a Semaphore directory, it leaves the files as they are, logs one `warn` and runs without a cache.
- For the bootstrap `flags` block, a saved copy is restored only when its `sources` and `segments` match the current config, and API-keyed vs. public mode matches.
- For flag set files, a saved copy is restored only under a `flagSets.sources` prefix that equals or covers the prefix it was read under.
- A flag set file, or a file of the `flags` block, that cannot be read after a restart (for example one that does not parse) is answered from its saved copy, as a running relay keeps the last good content, until a good version is read.

## Live reload (`SIGHUP`)

Send `SIGHUP` to reload the bootstrap file without restarting the process:

```shell
kill -HUP "$(pidof semaffore)"
```

- Only `flagSets.sources`, the `flags` block (`flags.sources`, `flags.segments`, `flags.apiKeys`), and `auth.adminKeys` are reloaded live on `SIGHUP` (segments files, flag files, and flag set files themselves continue to reload automatically by polling). If reading or validation fails (for example a syntax error or missing `fromEnv` variable), the reload is rejected, the previous configuration stays in force, and an `error` line is logged. `/info`'s `lastRejected` and `semaffore.reloads.rejected` record only a reload rejected because an admin key could not be loaded, or ended by an internal fault, so always check the error log for other reload failures.
- Valkey passwords configured with `{fromFile: PATH}` rotate without a restart or `SIGHUP` — see [Rotating a Valkey password](security.md#rotating-a-valkey-password).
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
2. In-flight HTTP requests finish within `server.shutdown.timeout`; remaining connections are closed at the deadline,
   and a `warn` line says how many. Open change streams get their close frames within the same time.
3. Configured usage exporters drain up to their `drainTimeout`.
4. OpenTelemetry flushes and stops (up to `3s`).
5. The process waits up to `5s` for any remaining work (such as a flag file reload) before exiting.

Maximum shutdown time from the first signal, before the last log lines are written:

```text
server.shutdown.drainDelay + server.shutdown.timeout + exporter drainTimeout + 3s + 5s
```

A **second** stop signal that arrives during steps 1 to 4 forces an immediate shutdown (cutting OpenTelemetry flushing
short if it is in progress). The exit code is then 1, also when nothing was left to cut. A second signal that arrives
later does not change the exit code. A clean shutdown after a single signal ends with exit code 0.

The last log lines wait until whatever reads standard error has taken them. After one further stop signal the wait is at most `1s` more, and the lines still queued then are lost; after a forced shutdown the wait is at most `1s`.

## Memory allocator tuning

On Linux you can lower the memory the relay uses when idle by turning off transparent huge pages. The cost is some extra CPU with very large numbers of flag sets. Transparent huge pages are on by default; turn them off like this:

```shell
MIMALLOC_ALLOW_THP=0 SEMAPHORE_CONFIG=/etc/semaffore/bootstrap.yaml semaffore
```

Next: [Probes, logs and telemetry](probes-and-observability.md).
