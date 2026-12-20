# Comparison results, 2026-12-19

Relays: semaffore at commit `3e3a739` (release build), semaphore (Go) at commit `481520ae` (built
`CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" ./cmd/relayproxy`, default PGO applied by the toolchain).
Setup: a quiet 24-core test machine (load average 0.3 to 1.1 during the 0.5 CPU pass), Docker, one relay at a time in a
`debian:stable-slim` container, S3 in gopherstack 1.10.3, segments in `valkey/valkey:9.1`, 100 flag sets of 20 flags,
1000 members per segment set, HTTP-only OFREP, `loadgen` (32 keep-alive connections, 100 keys and 2000 contexts
rotated) running in a container on the same machine, 5 s warm-up then 20 s per case, one run per pass, no tuning of either
side. Pass 1: relay limited to 0.5 CPU / 250 MB. Pass 2: 2 CPUs / 500 MB (same limits for both).
Usage export, tracing and metrics are off on the Go side and absent in semaffore. Go runs with in-process evaluation
and streams off. Equality: 263 of 263 requests equal in status, body (byte-identical), ETag, Cache-Control, Vary in both passes.

Cautions: at 2 CPUs the load generator shares the machine and may limit the highest numbers (read ratios, not absolutes);
the load average in pass 2 rose to 2.7 to 4.9 because of the generator itself. The Go side makes `hmget` calls that
semaffore does not (the listed `hmget` counts); both list `scard` and `sscan` for held segments; neither sends
`smismember` in the measured windows. At 0.5 CPU the bulk p99 of semaffore (50 ms) is CPU-quota throttling.

## Pass 1: 0.5 CPU / 250 MB
Equality: 263 requests; status equal 263; status and JSON body equal 263; byte-identical bodies 263; ETag, Cache-Control and Vary equal 263.


| case | Go rps | Go p50 ms | Go p99 ms | Rust rps | Rust p50 ms | Rust p99 ms | rps ratio (R/G) | p99 ratio (R/G) | Go codes/errors | Rust codes/errors |
|---|---|---|---|---|---|---|---|---|---|---|
| a_single_plain | 32731 | 0.20 | 19.00 | 57483 | 0.28 | 0.46 | 1.76 | 0.02 | {'200': 654622} {} | {'200': 1149667} {} |
| b_single_targeting | 31487 | 0.21 | 48.31 | 53043 | 0.31 | 0.49 | 1.68 | 0.01 | {'200': 629745} {} | {'200': 1060855} {} |
| c_single_segment | 26593 | 0.25 | 66.83 | 49434 | 0.33 | 0.53 | 1.86 | 0.01 | {'200': 531855} {} | {'200': 988683} {} |
| d_bulk_20 | 17058 | 0.39 | 75.03 | 16497 | 1.03 | 50.41 | 0.97 | 0.67 | {'200': 341168} {} | {'200': 329935} {} |
| e_bulk_304 | 17899 | 0.37 | 74.96 | 16417 | 1.03 | 50.60 | 0.92 | 0.68 | {'304': 357989} {} | {'304': 328334} {} |

| metric | Go | Rust | ratio (R/G) |
|---|---|---|---|
| start to /readyz (s) | 0.4 | 0.38 | 0.95 |
| idle after load RSS (MiB, docker stats) | 55.25 | 26.48 | 0.48 |
| peak RSS during load (MiB) | 63.89 | 28.32 | 0.44 |
| idle after load CPU (%) | 0.33 | 0.11 | 0.33 |
| binary size (bytes) | 120783008 | 42857208 | 0.35 |
| S3 change to new answer (s, poll 30 s) | 4.02 | 6.02 | 1.50 |

OOMKilled: Go false, Rust false. Load average (1 min) at start/end: Go 0.29/0.45, Rust 0.42/1.06.

Valkey commands during each measured window (INFO commandstats delta):
- a_single_plain: Go {'ping': 36, 'sscan': 400, 'info': 1, 'scard': 400, 'hmget': 400}, Rust {'sscan': 400, 'info': 1, 'scard': 400}
- b_single_targeting: Go {'ping': 36, 'sscan': 500, 'info': 1, 'scard': 500, 'hmget': 500}, Rust {'sscan': 500, 'info': 1, 'scard': 500}
- c_single_segment: Go {'ping': 34, 'sscan': 400, 'info': 1, 'scard': 400, 'hmget': 400}, Rust {'sscan': 400, 'info': 1, 'scard': 400}
- d_bulk_20: Go {'ping': 28, 'sscan': 500, 'info': 1, 'scard': 500, 'hmget': 500}, Rust {'sscan': 500, 'info': 1, 'scard': 500}
- e_bulk_304: Go {'ping': 31, 'sscan': 400, 'info': 1, 'scard': 400, 'hmget': 400}, Rust {'sscan': 400, 'info': 1, 'scard': 400}

Load average (1 min) before each case: a_single_plain: Go 0.26 Rust 0.38; b_single_targeting: Go 0.56 Rust 0.28; c_single_segment: Go 1.49 Rust 1.15; d_bulk_20: Go 1.06 Rust 1.93; e_bulk_304: Go 0.64 Rust 1.51
Usage export, tracing and metrics are off on Go and absent in semaffore. One run, no tuning.

## Pass 2: 2 CPUs / 500 MB
Equality: 263 requests; status equal 263; status and JSON body equal 263; byte-identical bodies 263; ETag, Cache-Control and Vary equal 263.


| case | Go rps | Go p50 ms | Go p99 ms | Rust rps | Rust p50 ms | Rust p99 ms | rps ratio (R/G) | p99 ratio (R/G) | Go codes/errors | Rust codes/errors |
|---|---|---|---|---|---|---|---|---|---|---|
| a_single_plain | 135746 | 0.19 | 0.98 | 175397 | 0.18 | 0.36 | 1.29 | 0.36 | {'200': 2714930} {} | {'200': 3507943} {} |
| b_single_targeting | 129815 | 0.20 | 1.02 | 185860 | 0.17 | 0.33 | 1.43 | 0.32 | {'200': 2596309} {} | {'200': 3717193} {} |
| c_single_segment | 110389 | 0.23 | 1.17 | 180606 | 0.17 | 0.33 | 1.64 | 0.28 | {'200': 2207783} {} | {'200': 3612130} {} |
| d_bulk_20 | 71061 | 0.37 | 1.81 | 83620 | 0.37 | 0.69 | 1.18 | 0.38 | {'200': 1421216} {} | {'200': 1672403} {} |
| e_bulk_304 | 74539 | 0.35 | 1.79 | 66569 | 0.47 | 0.92 | 0.89 | 0.51 | {'304': 1490788} {} | {'304': 1331380} {} |

| metric | Go | Rust | ratio (R/G) |
|---|---|---|---|
| start to /readyz (s) | 0.31 | 0.39 | 1.24 |
| idle after load RSS (MiB, docker stats) | 56.21 | 30.17 | 0.54 |
| peak RSS during load (MiB) | 64.61 | 33.28 | 0.52 |
| idle after load CPU (%) | 0.34 | 0.12 | 0.35 |
| binary size (bytes) | 120783008 | 42857208 | 0.35 |
| S3 change to new answer (s, poll 30 s) | 4.52 | 5.02 | 1.11 |

OOMKilled: Go false, Rust false. Load average (1 min) at start/end: Go 0.98/2.93, Rust 2.69/3.63.

Valkey commands during each measured window (INFO commandstats delta):
- a_single_plain: Go {'ping': 36, 'sscan': 400, 'info': 1, 'scard': 400, 'hmget': 400}, Rust {'sscan': 400, 'info': 1, 'scard': 400}
- b_single_targeting: Go {'ping': 36, 'sscan': 500, 'info': 1, 'scard': 500, 'hmget': 500}, Rust {'sscan': 500, 'info': 1, 'scard': 500}
- c_single_segment: Go {'ping': 38, 'sscan': 400, 'info': 1, 'scard': 400, 'hmget': 400}, Rust {'sscan': 400, 'info': 1, 'scard': 400}
- d_bulk_20: Go {'ping': 35, 'sscan': 500, 'info': 1, 'scard': 500, 'hmget': 500}, Rust {'sscan': 500, 'info': 1, 'scard': 500}
- e_bulk_304: Go {'ping': 36, 'sscan': 400, 'info': 1, 'scard': 400, 'hmget': 400}, Rust {'sscan': 400, 'info': 1, 'scard': 400}

Load average (1 min) before each case: a_single_plain: Go 1.14 Rust 2.96; b_single_targeting: Go 2.31 Rust 3.95; c_single_segment: Go 3.35 Rust 4.21; d_bulk_20: Go 3.17 Rust 4.46; e_bulk_304: Go 3.23 Rust 4.87
Usage export, tracing and metrics are off on Go and absent in semaffore. One run, no tuning.

## Bulk evaluation: what was found

Go memoises only the TAG of a bulk answer (key: flag set identity, context hash, flag list; 8192 entries, oldest
evicted), and only when every requested flag is static (no dynamic segment, rollout or schedule); the body is always
evaluated and encoded. This flag set has a segment flag and a percentage flag, so Go evaluates every bulk request here
(also the 304 ones), as semaffore does. Nothing like it was ported: the memo would not change these cases.
Measured on an unthrottled run (2 pinned cores, file source, same flag sets), relay CPU per request:
semaffore bulk 65 us, single 27 us; Go bulk 86 us, single 52 us. Bulk is not more expensive per request than in Go. The
earlier p50 gap (2.5 ms against 1.1 ms) did not reproduce on the quiet machine at 2 CPUs (0.37 / 0.37 ms); at 0.5 CPU the
bulk case sits exactly at the CPU quota, where the median depends on how the quota stalls fall and the p99 is the 50 ms
throttle period. 304 answers cost the same as 200s in both (the body is evaluated and hashed).
