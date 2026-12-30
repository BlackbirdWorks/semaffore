# Provider tests

`task provider-tests` runs every provider client against the built relay. It needs Docker.

The clients run in the driver images of [ofrep-providers](https://github.com/BlackbirdWorks/ofrep-providers) (its
`docs/driver.md` is the contract): long-running containers that hold the real SDKs and answer requests. They hold no
tests. Everything that is expected of a client is a table in `crates/semaffore/tests/providers.rs`, a client by a
feature. The test starts the relay and one container of each image, writes a flag set for each row, changes it and
asserts what each SDK answers. The relay reads the flag sets from the S3 emulator (gopherstack) and the dynamic
segments from Valkey, whose members `tools/sdkwriter` writes, so the Go toolchain is needed too.

The drivers reach the relay as `relay`, which the test maps to the host.

## What is here

| Path | What it is |
|---|---|
| `compose.yaml` | the driver images, pinned by tag and by the digest of the multi-platform index; Dependabot moves the pins |
| `versions.json` | the SDK of every kind of every image; an image bump that moves one fails until the line is updated |
| `bootstrap.yaml` | the settings of the relay under test |
| `ofrep-scenarios/`, `ofrep-document/`, `SOURCE.json` | copies of semaphore's scenarios and of the OFREP document, with their hashes; `copy.sh` makes them |
| `flags.yaml`, `flags-scenarios.json` | the flags of the GO Feature Flag provider suites and what each SDK is asked |
| `segments/` | the flag and the static segment of the segment rows |

The `README.md` in `ofrep-scenarios/` is semaphore's own and speaks of its suites.

## Behind a mirror

Behind a registry mirror, name its host (and path) in place of `ghcr.io`; the digests stay the same:

```sh
PROVIDER_IMAGE_REGISTRY=mirror.example/ghcr task provider-tests
```

The emulator and differential tests (`task test-emulator`, `task coverage`) start containers too: `IMAGE_REGISTRY` is put
in front of the full name of each of their images (`mirror.example/proxy/ghcr.io/...`); unset, the names are as written.

```sh
IMAGE_REGISTRY=mirror.example/proxy task test-emulator
```
