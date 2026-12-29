# Security

This page covers how to keep flags and credentials safe: API keys, secrets, TLS, store permissions, and the private ops port.

Read it before you expose the relay. Flag set files need `apiKeys` unless marked `public: true`. TLS is off until you add `tls` to a listener. The relay does not write keys or evaluation contexts to logs, errors or traces.

## Flag set API keys vs. admin keys

- Send flag set keys in `X-API-Key: <your-api-key>` or `Authorization: Bearer <your-api-key>` (change streams also accept `?apiKey=` for browser `EventSource` clients).
- `auth.adminKeys` **never** evaluate flags. Sending an admin key to an OFREP endpoint returns `401`.
- If an admin key collides with a flag set's API key, Semaffore **disables that key** (it is not routed to the flag set either, so clients receive `401`), logs an error, and reports the collision in `/info`. Keep admin keys completely distinct from client keys.
- `401` responses use fixed JSON messages without echoing keys: missing or malformed header values return `"missing value in request header"` or `"invalid value in request header"`, while unknown keys, disabled colliding keys, and admin keys sent in the same header share the same fixed response (for example `"Unauthorized"` for `X-API-Key`).

## Secret references

Never write credentials inline in `bootstrap.yaml`. Use a secret reference with exactly one of:

| Field | Source |
| --- | --- |
| `fromEnv` | Name of an environment variable (`^[A-Za-z_][A-Za-z0-9_]*$`). |
| `fromEnvB64` | Name of an environment variable containing base64-encoded bytes. |
| `fromFile` | Path to a file on disk (such as a Kubernetes mounted secret). |

Secret references are supported for Valkey passwords, S3 `static` keys and `assumeRole` `externalId`, and `auth.adminKeys`. Listener TLS `tls.cert` and `tls.key` accept `fromEnv` and `fromEnvB64` only — `fromFile` is rejected there; use `certFile` and `keyFile` for mounted certificate and key files.

## Rotating a Valkey password

A connection whose `password` is `{fromFile: PATH}` reads the file again whenever it makes a new client, so you can rotate the password with no restart and no `SIGHUP` (`fromEnv` and `fromEnvB64` are read at startup only).

In this order, with a server ACL user:

1. Add the new password beside the old one: `ACL SETUSER <user> ><new>`.
2. Write the new password to the file referenced by `fromFile`.
3. Remove the old password: `ACL SETUSER <user> <<old>`.

Open connections stay logged in. If one drops and the old password is refused, Semaffore connects again with the new file (until then, lookups follow `onError`). An empty or blank file is refused at startup; during rotation, it is not used and a warning names the setting.

## Listener TLS

Configure TLS directly on any listener in `server.listeners`:

```yaml
server:
  listeners:
    - name: api
      address: ":1031"
      protocols: [http1, h2]
      tls:
        minVersion: "1.3"              # "1.2" or "1.3"
        certFile: /etc/tls/tls.crt
        keyFile: /etc/tls/tls.key
```

You can also supply certificates via inline secret references (`tls.cert`, `tls.key`, using `fromEnv` or `fromEnvB64` — not `fromFile`) or generate a development self-signed certificate (`tls.selfSigned.hosts: ["localhost", "127.0.0.1"]`).

## Separate API and ops listeners

Always bind the ops listener (`role: ops`) to `127.0.0.1` or a private pod/admin interface. It has no API key check, serves diagnostic metadata on `/info`, and refuses browser requests carrying `Sec-Fetch-Site: cross-site` with `403`.

Do **not** set `maxConnections` on the ops listener, or health probes can queue behind client traffic. Put `maxConnections` on the `api` listener only.

## Store permissions

- **S3**: grant read-only access only (`s3:GetObject`, plus `s3:ListBucket` when using `prefix:` or start-up checks). Prefer IAM roles (`credentials.type: chain`, `webIdentity`, or `assumeRole`) over static keys.
- **Valkey**: enable TLS (`tls.enable: true`) and ACLs. Note that `MULTI`/`EXEC` are in neither `@read` nor `@write`, and usage delivery markers need `GET` (without `GET`, markers turn off and counts can be double-counted):
  - **Segments**: `SMISMEMBER` (`set`), `EXISTS` (`keys` or `missingKey: unknown`), `SSCAN` (snapshots), `GET` (version key), optional `HMGET` (`:meta`), optional `MULTI`/`EXEC` when `atomic` is unset (required when `atomic: true`). Lookup sets held in memory (`lru.hold`, on by default) also use `SCARD` and `SSCAN`; both are optional. `INFO` or `CLIENT ID` is recommended for snapshot segments and held sets, and not required: `INFO` tells which server answered each page of a large set, `CLIENT ID` only that the connection changed. On a cluster with replica reads, and for a node with no host in `CLUSTER SLOTS`, the scan uses `INFO` (with `MULTI` and `EXEC`) and `CLIENT ID` does not identify the server that answers (see the link below).
  - **Usage export**: `MULTI`, `EXEC`, `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE`, `PERSIST` (when `lastUsedRetention: 0s`), plus optional `SET` and `GET`.
  - **Connection**: `PING`, `INFO`, `CLIENT|SETINFO`, `CLIENT|SETNAME`, plus `CLUSTER SLOTS` and `ASKING` on a cluster, and `SELECT` when `db` is not `0`.
  - See [Valkey ACL permissions](s3-and-valkey.md#6-valkey-acl-permissions) for example `ACL SETUSER` commands.
- `s3.caBundleFile`, Valkey `tls.serverName`, and Valkey `sentinel` are refused.

## Protecting `cacheDir`

When `cacheDir` is set, Semaffore saves a copy of the served flag data to disk so it can start even during a brief S3 outage. **The saved copy contains flag set API keys.** Restrict directory permissions to the relay's user (for example `0700`) and avoid world-readable volumes.

## Logs and tracing hygiene

- Semaffore never writes API keys, targeting keys, evaluation contexts, flag values, or raw store error strings into log lines, error messages, or OpenTelemetry spans.
- `observability.logging` holds third-party crates at `warn`, and AWS SDK / OpenTelemetry libraries at `error`, preventing accidental leakage of STS details or collector responses.
- When opting into `spanAttributes` (headers or flag metadata on spans), Semaffore blocks a **fixed list of 16 built-in credential header names** (such as `Authorization`, `Cookie`, and `X-API-Key`) plus anything listed in `refusedHeaders`. Custom sensitive headers outside that list (such as `x-service-secret`) are not blocked automatically, so list them in `refusedHeaders` and do not select them. A bootstrap file asking for a blocked header fails to start; in a flag file, a built-in credential header fails flag validation and a header in `refusedHeaders` excludes the flag during loading.

## Supply chain verification

Release images and Linux archives are signed with keyless cosign and carry GitHub build provenance attestations and SPDX SBOMs. See [Verify a release](install.md#verify-a-release).

Next: [Run, reload and stop](run-reload-stop.md).
