# Relay comparison: semaffore (Rust) vs semaphore (Go)

`toolkit bench compare` (needs [toolkit](https://github.com/BlackbirdWorks/toolkit), docker, the aws CLI and `loadgen`) compares both relays on one HTTP-only
OFREP deployment shape: 100 flag sets of 20 boolean flags (one YAML file per set in S3, an API key per set, plain
strings generated at run time), segment members in Valkey 9.1, pod limits 0.5 CPU and 250 MB.

Run (RUN is a scratch directory; build both binaries in release form first):

    toolkit bench compare gen RUN
    toolkit bench compare up RUN                 # gopherstack (S3) and Valkey containers, upload, seed
    toolkit bench compare relay RUN go GO_BINARY
    toolkit bench compare relay RUN rust RUST_BINARY
    toolkit bench compare down RUN
    toolkit bench compare report RUN             # RUN/result.md

Run from the repository root, where `loadgen` is found at `target/release/loadgen` (`--loadgen` or `LOADGEN` names
another one).

What it does: one relay at a time in a `debian:stable-slim` container (`--cpus 0.5 --memory 250m --network host`,
binary mounted in), 200 sampled requests sent to both and compared (status and body), then five cases (single plain,
single targeting, single segment, bulk of 20, bulk answered 304), each 5 s warm-up and 20 s at 32 keep-alive
connections. It records requests per second, p50, p99, start to `/readyz`, memory (docker stats, sampled every
1.5 s under load), binary size and the time from a changed S3 object to the new answer.

One bootstrap file serves both relays; the Go run appends `server.inProcessEvaluation: false`, `server.streams` off
and `observability.metrics.enabled: false`. The Go binary is built as its release does:
`CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" ./cmd/relayproxy` (the toolchain applies `default.pgo`).

Limits of the comparison: `loadgen` rotates the 100 API keys and the 2000 contexts of a pre-generated plan. The machine is shared and not quiet: read the ratios and the load average, not the raw numbers.
NOT yet comparable: usage export, tracing, runtime metrics (semaffore has none; they are off on the Go side), TLS,
streams, a replica or cluster Valkey.

## Before/after of two semaffore builds

`toolkit bench proving` takes two semaffore binaries and runs them interleaved (A, B, A, B) on the data set, containers and
`loadgen` of `bench compare`, natively and with no CPU or memory limit, and records the relay's CPU time per request
(`/proc/<pid>/stat`), latency and the calls the store saw. `request` covers the request path (`PROVING_CASES=a,b` picks cases; `single_enrichment` runs with eight
`contextEnrichment` entries), `public` a bulk over
several public flag sets with a segment store 5 ms away, `cluster` a bulk of cache misses on three Valkey nodes.

    toolkit bench proving request|public|cluster RUN BEFORE_BINARY AFTER_BINARY     # results in RUN/<mode>.jsonl
