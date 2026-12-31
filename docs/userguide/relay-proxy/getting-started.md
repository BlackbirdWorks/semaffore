# Quick start

Run Semaffore on your machine in a few minutes, reading flags from a local directory. You need no Docker, Valkey or AWS account. Use this to try the relay or to test flag files before you publish them.

You will write a bootstrap file (the relay's settings) and a flag file, check them, start the relay, evaluate the flag, change it while the relay runs, and clean up.

Run every command below in the same shell and directory. To read from an S3 bucket instead, see [Quick start with S3](getting-started-s3.md).

Prerequisite: `semaffore` on your `PATH` (see [Install](install.md)).

## 1. Write the bootstrap file

The `files` connection points to `./store`. The `flags` block puts every file under `flags/` into the `default` flag set. Because `flags.apiKeys` is empty, the `default` flag set is public (no key required). The relay polls every 2 seconds.

```shell
mkdir semaffore-quickstart && cd semaffore-quickstart
mkdir -p store/flags
cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  files:
    type: file
    path: ./store
flags:
  sources:
    - {connection: files, prefix: flags/}
flagSets:
  pollInterval: 2s
server:
  listeners:
    - {name: api, address: "127.0.0.1:1031"}
    - {name: ops, role: ops, address: "127.0.0.1:1032"}
YAML
```

::: tip Flags or variables
`--config`, `--listen` and the other [flags](run-reload-stop.md#starting-the-relay) do what their `SEMAPHORE_*` variables do, and win over them. See [Bootstrap file](bootstrap-config.md).
:::

## 2. Write a flag file

Create `store/flags/checkout.yaml` with one boolean flag:

```shell
cat > store/flags/checkout.yaml <<'YAML'
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
YAML
```

## 3. Validate before starting

`semaffore check` runs the same YAML readers and rule checks that the relay runs at startup, without starting a server or resolving secret references:

```shell
semaffore check bootstrap.yaml ./store
```

Exit code `0` means no errors were found (warnings are allowed). See [Check files (`semaffore check`)](../tooling/check.md).

## 4. Start the relay

Start Semaffore in the background and wait for `/readyz` on the ops listener:

```shell
SEMAPHORE_CONFIG=bootstrap.yaml semaffore > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1032/readyz > /dev/null; do sleep 1; done
```

## 5. Evaluate the flag over OFREP

Send a single-flag OFREP request with a targeting context:

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'Content-Type: application/json' \
  -d '{"context": {"targetingKey": "user-123"}}'
```

Expected response shape:

```json
{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

## 6. Change the flag without restarting

Update `defaultRule` to `disabled`. Write to a temporary file and rename it so the relay never observes a half-written file:

```shell
sed 's/variation: enabled/variation: disabled/' store/flags/checkout.yaml > checkout.tmp
mv checkout.tmp store/flags/checkout.yaml

for i in $(seq 30); do
  curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout \
    -H 'Content-Type: application/json' \
    -d '{"context": {"targetingKey": "user-123"}}' > answer.json
  grep -q '"value":false' answer.json && break
  sleep 1
done
cat answer.json
```

Within one `pollInterval` (2 seconds), Semaffore picks up the change and serves `"value":false`.

With an S3 source, a throttled relay can pick a change up later: when S3 answers with `Retry-After`, nothing is asked of that connection before the time it named, and the last good flags stay served (see [Troubleshooting](troubleshooting.md)).

## 7. Clean up

```shell
kill "$(cat relay.pid)"
cd ..
rm -rf semaffore-quickstart
```

## Next steps

- Read flags from S3: [Quick start with S3](getting-started-s3.md).
- Add Valkey dynamic segments and usage tracking: [S3 flags and Valkey segments](s3-and-valkey.md).
- Protect flag sets with API keys: [Public flag sets](public-flag-sets.md) and [Security](security.md).
- Call Semaffore from an application: [OFREP & client caching](../openfeature/ofrep.md) and [OpenFeature SDKs](../openfeature/sdks.md).
- Write targeting rules and rollouts: [Flag format](../configure-flags/create-flags.md) and [Targeting rules](../configure-flags/target-with-flags.md).
