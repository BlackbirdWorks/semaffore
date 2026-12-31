# Quick start with S3

Keep your flag files in an S3 bucket (or an S3-compatible store such as MinIO) and let the relay read them from there. The relay checks the bucket regularly and applies changes without a restart.

Use this in production, where several relays need the same flags. You turn it on with a `connections` entry of `type: s3` in the bootstrap file, and point `flagSets.sources` at it.

## Bucket layout

A clean multi-team layout separates flag set manifests, flag definitions, and segment definitions under prefixes:

```text
s3://<your-bucket>/
  flagsets/
    checkout.yaml
    banner.yaml
  flags/
    checkout.yaml
    banner.yaml
  segments/
    checkout.yaml
```

A `prefix` is treated as a folder (a trailing `/` is added if omitted), so `prefix: team` never reads objects under `team-secret/`.

## Required IAM permissions

What credentials need depends on how you reference objects:

| Config form | Required S3 permissions |
| --- | --- |
| `key: flags/checkout.yaml` (in `flags` or a flag set file) | `s3:GetObject` (no listing) |
| `prefix: flags/` (in `flagSets.sources`, `flags`, or a flag set file) | `s3:ListBucket` and `s3:GetObject` |
| Start-up connection check (`HeadBucket`) | `s3:ListBucket` |

At start the relay sends one `HeadBucket` for each S3 connection and logs `connection check passed` or `connection check failed`. A failed check is only a warning: it never stops the start. With `key` entries alone and no `s3:ListBucket`, the check fails with `permission` and your flags are still read.

A minimal read-only IAM policy for one bucket:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::<your-bucket>"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::<your-bucket>/*"
    }
  ]
}
```

## Bootstrap file

Use the default AWS credential chain (IRSA, EC2 instance profile, ECS task role, or standard AWS environment variables):

```yaml
version: 2
connections:
  control:
    type: s3
    region: us-east-1
    bucket: <your-bucket>
flagSets:
  pollInterval: 30s
  jitter: 0.1
  sources:
    - connection: control
      prefix: flagsets/
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, role: ops, address: "127.0.0.1:1032"}
```

::: info `flagSets.sources` requires `prefix`
Unlike `flags.sources`, entries in `flagSets.sources` accept `prefix` only — not `key`.
:::

## Flag set file

Every flag set file must declare either `apiKeys` or `public: true` (never both and never neither). Quote keys that could parse as a number, boolean, or date.

```yaml
# s3://<your-bucket>/flagsets/checkout.yaml
name: checkout
apiKeys:
  - "<your-api-key>"
flags:
  - key: flags/checkout.yaml
```

For a keyless set intended for public browser clients, set `public: true`:

```yaml
# s3://<your-bucket>/flagsets/banner.yaml
name: banner
public: true
flags:
  - key: flags/banner.yaml
```

See [Public flag sets](public-flag-sets.md).

## Credential modes and S3-compatible endpoints

`connections.<name>.credentials.type` supports four modes:

| Mode | Fields |
| --- | --- |
| `chain` (default) | Standard AWS SDK provider chain. |
| `static` | `accessKeyId`, `secretAccessKey`, optional `sessionToken` (each as a [secret reference](security.md#secret-references)). |
| `assumeRole` | `roleArn`, optional `sessionName`, `externalId` (secret reference), `stsEndpoint`. |
| `webIdentity` | `roleArn`, `tokenFile`, optional `sessionName`, `stsEndpoint`. |

For S3-compatible stores (such as MinIO or local emulators), add `endpoint` and `pathStyle: true`:

```yaml
connections:
  control:
    type: s3
    region: us-east-1
    bucket: <your-bucket>
    endpoint: http://127.0.0.1:4566
    pathStyle: true
    timeouts:
      connect: 2s
      request: 10s
    retry:
      maxAttempts: 3
      maxBackoff: 2s
```

::: warning Refused setting
`caBundleFile` on an `s3` connection is refused at startup. Configure custom TLS trust through your container/OS CA store instead (or `OTEL_EXPORTER_OTLP_CERTIFICATE` for OTLP telemetry).
:::

## Flag file

Create the `flags/checkout.yaml` file referenced by the `checkout` manifest above:

```yaml
# s3://<your-bucket>/flags/checkout.yaml
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
```

## Validate and upload

Keep your bucket layout in git (matching the `flagsets/`, `flags/`, and optional `segments/` prefixes) and run `semaffore check` in CI before syncing to S3:

```shell
semaffore check bootstrap.yaml ./bucket
aws s3 sync ./bucket "s3://<your-bucket>/"
```

The checker validates the bootstrap file, every flag set file, every referenced flag and segments file, API key collisions, and duplicate segment definitions without touching AWS.

## Start and verify

```shell
SEMAPHORE_CONFIG=bootstrap.yaml semaffore
```

Check `/readyz` and `/info` on the ops listener:

```shell
curl -s http://127.0.0.1:1032/readyz
curl -s http://127.0.0.1:1032/info | jq '.config.flagSources, .config.flagSets'
```

Evaluate a flag from the `checkout` flag set:

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'X-API-Key: <your-api-key>' \
  -H 'Content-Type: application/json' \
  -d '{"context": {"targetingKey": "user-123"}}'
```

Next: [S3 flags and Valkey segments](s3-and-valkey.md).
