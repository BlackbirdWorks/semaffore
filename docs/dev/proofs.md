# Arithmetic proofs

[Kani](https://github.com/model-checking/kani) runs bounded model checks with CBMC over small pure functions that take
plain values (arithmetic, indexing, slicing, and bit packing). Every harness lives behind `cfg(kani)`, so shipped builds
and normal `cargo test` runs are unchanged, and no proof dependency is added to `Cargo.toml` or `Cargo.lock`.

## How to run it

Install the pinned official Kani release (`0.69.0`, CBMC `6.11.0`) and its matching bundle:

```sh
cargo install --locked kani-verifier --version 0.69.0
cargo kani setup
task kani
```

`task kani` writes build artifacts to `target/kani` and checks `semaffore-breaker`, `semaffore-eval`,
`semaffore-config`, and `semaffore-rules`. The weekly workflow `.github/workflows/kani-weekly.yaml` installs the
`x86_64-unknown-linux-gnu` release bundle from `model-checking/kani`, verifies its SHA-256 digest before running
`cargo kani setup --use-local-bundle`, and is not part of `ci-ok`.

## Surveyed own arithmetic

| Area | File | Status |
| --- | --- | --- |
| Stalled-client bit packing and call threshold | `crates/semaffore-breaker/src/stall.rs` | Proved (`Tally`, `Stall::counts`) |
| Refused-feature retry wait and due time | `crates/semaffore-breaker/src/recheck.rs` | Proved (`initial_wait`, `next_wait`, `due_at`) |
| Percentage bucket ranges and FNV-1a modulus bound | `crates/semaffore-eval/src/bucket.rs` | Proved (`trunc_u32`, `hash`, `modulus_of`, `Walk::take`, `place_of`) |
| Progressive rollout duration, interpolation, and clamp | `crates/semaffore-eval/src/engine.rs` | Proved (`progressive_seconds`, `clamp_progressive`, `progressive_current`) |
| Flag date reader field and epoch arithmetic | `crates/semaffore-config/src/date.rs` | Proved (`Cursor::fixed`, `Cursor::fraction`, `time_of_day`, `zone_offset`, `epoch_nanos`) |
| Go JSON float range classifier and exponent sign insertion | `crates/semaffore-config/src/gojson.rs` | Proved (`uses_plain_form`, `exponent_plus_at`); `core::fmt::float` stays outside Kani |
| Exact integer/float conversions and hex-float scaler | `crates/semaffore-rules/src/num.rs` | Proved (`int_to_float`, `cmp_float_int`, `scale`) |

Out of scope for Kani (covered by fuzzing, property tests, golden replay, and `loom` instead): `serde` / YAML parsing,
async code, cryptographic hashing (`aws-lc-rs`), long strings, and `core::fmt::float` formatting inside `go_exponent`.

## Proof harnesses, bounds, and run times

Measured with Kani `0.69.0` (CBMC `6.11.0`) on `aarch64-apple-darwin` (wall-clock solver time reported by Kani):

| Crate | File | Harness | Property | Bound | Time |
| --- | --- | --- | --- | --- | --- |
| `semaffore-breaker` | `src/recheck.rs` | `retry_due_never_not_armed` | `due_at(now, ms) < NOT_ARMED` for every `Duration` and `ms` | Full `u64` `ms`, full `u64` secs / valid nanos | 0.05 s |
| `semaffore-breaker` | `src/recheck.rs` | `retry_wait_never_exceeds_cap_or_zero` | `initial_wait`, and `next_wait` of it (one doubling), stay in `1 ms..=cap`, and `due_at != NOT_ARMED` | Whole seconds `1..=2^30` s (~34 years) for `first`/`cap`, `0..=2^30` s for `now` | 56.23 s |
| `semaffore-breaker` | `src/stall.rs` | `stall_counts_no_panic_and_monotone` | `Stall::counts` never panics and is monotone in `waited` | Full `Duration` domain | 0.23 s |
| `semaffore-breaker` | `src/stall.rs` | `tally_pack_unpack_roundtrip` | `Tally` pack/unpack round-trips with no field overflow into a neighbor | `count <= 15`, `spread <= 4095`, `last <= 2^48 - 1`, full `u64` words | 0.02 s |
| `semaffore-breaker` | `src/stall.rs` | `tally_add_preserves_field_bounds` | `Tally::add` keeps `count <= CALLS`, `spread <= SPAN`, `last <= LAST_MASK`, and round-trips | Full `u64` word, `add in {1, CALLS}`, `at <= LAST_MASK` | 0.09 s |
| `semaffore-breaker` | `src/stall.rs` | `tally_add_arbitrary_now_roundtrip` | `Tally::add` keeps `last` exact across `word()` for any `Duration` | Full `u64` word, full `Duration` domain | 0.10 s |
| `semaffore-eval` | `src/bucket.rs` | `trunc_u32_never_panics_and_saturates` | `trunc_u32` never panics, maps NaN/`<= 0` to `0`, and saturates above `u32::MAX` | Full `f64` domain | 0.02 s |
| `semaffore-eval` | `src/bucket.rs` | `hash_in_modulus_range` | `hash` never overflows, gives `0` for modulus `0`, and stays `< modulus` otherwise | Flag key fixed to `a`, one symbolic ASCII bucketing-key byte (`unwind(4)`), full `u32` modulus | 0.61 s |
| `semaffore-eval` | `src/bucket.rs` | `bucket_index_inside_variation_table` | The index that `Walk::take` and `place_of` choose, under `modulus_of`, is `< 3` and has a positive share for valid percentages | 3 symbolic `f64` shares (`unwind(4)`), full `u32` hash | 2.63 s |
| `semaffore-eval` | `src/engine.rs` | `progressive_seconds_positive_and_finite` | `progressive_seconds` is finite and in `1e-9..=9_223_372_037.0` for `to > from` | Full `i128` domain | 1.75 s |
| `semaffore-eval` | `src/engine.rs` | `progressive_clamp_bounds` | `clamp_progressive` is finite, stays in `[initial, end]`, and truncates `<= 100_000` | Full valid `f64` endpoints, all non-NaN `f64` `current` | 0.39 s |
| `semaffore-eval` | `src/engine.rs` | `progressive_interpolation_bounds` | `progressive_current` returns `None` iff `end <= initial` and stays within `[eff_initial, eff_end]` | 6 boundary windows (`0`, `1 ns`, `1 s`, `100_000_000 s`, `i64::MAX`, `i64::MAX + 2`), 7x8 boundary percentages, `now in 0..=i64::MAX + 2` | 5.45 s |
| `semaffore-config` | `src/date.rs` | `date_cursor_fixed_and_fraction` | `Cursor::fixed` fits in `0..10^count`; `Cursor::fraction` returns `0..1_000_000_000` | Slice up to 8 bytes (`unwind(10)`), `count in 1..=4` | 1.45 s |
| `semaffore-config` | `src/date.rs` | `date_time_and_zone_arithmetic` | `time_of_day` stays in `0..86_400`; `zone_offset` stays in `-90_000..=90_000` | Slice up to 10 bytes (`unwind(12)`), `sep in {'T', ' '}`, `loose in {false, true}` | 20.16 s |
| `semaffore-config` | `src/date.rs` | `date_epoch_assembly_no_overflow` | `epoch_nanos` equals the checked computation, so it neither overflows `i128` nor saturates | Years `0000..9999`, valid time, offset, and fraction ranges | 0.07 s |
| `semaffore-config` | `src/gojson.rs` | `go_float_range_classifier_exact` | `uses_plain_form` accepts `±0.0` and `[1e-6, 1e21)` and rejects everything else | Full `f64` domain | 0.26 s |
| `semaffore-config` | `src/gojson.rs` | `go_exponent_sign_insert_no_panic` | `exponent_plus_at` never panics and returns `1..=len` right after the `'e'`, and `None` only with no `'e'` or with `'-'` after it | ASCII slice up to 6 bytes (`unwind(8)`) | 55.93 s |
| `semaffore-rules` | `src/num.rs` | `int_to_float_finite_and_exact` | `int_to_float` is finite and round-trips through `float_to_int` for `|v| <= 2^53` | Full `i64` domain | 13.09 s |
| `semaffore-rules` | `src/num.rs` | `cmp_float_int_total_and_consistent` | `cmp_float_int` returns `None` iff NaN and matches `k.cmp(&i)` for exact integer floats | Full `f64` and `i64` domains | 5.94 s |
| `semaffore-rules` | `src/num.rs` | `scale_never_panics` | `scale` never panics, shifts out of range, or returns NaN | Full `u128`, `exponent in -2000..=2000` (`unwind(6)`) | 4.10 s |

The times of `bucket_index_inside_variation_table`, `date_epoch_assembly_no_overflow` and
`go_exponent_sign_insert_no_panic` were measured before their last change (shared product functions, and the `None`
assertion). The changed harnesses have not been run since.

## Defects found and fixed

1. **`Recheck::new` allowed `first > cap`** (`crates/semaffore-breaker/src/recheck.rs`): `refuse` armed `self.first` without clamping to `self.cap`. Fixed via `initial_wait(first, cap)` (`first.min(cap)`) in `Recheck::new`. Regression row: `initial_wait_does_not_exceed_cap::case_1_first_above_cap`. Go hardcodes `1m` and `15m`, so it cannot hit this.
2. **`Tally::add` did not clamp timestamps to 48 bits** (`crates/semaffore-breaker/src/stall.rs`): timestamps at or past `2^48` ms wrapped when packed into `Tally::word()`, breaking timestamp round-trip and resetting stall counts spuriously across the boundary. Fixed by clamping `at = at.min(LAST_MASK)` in `Tally::add`. Regression row: `unanswered_across_48_bit_ms_boundary::case_1_past_48_bit_timestamp`. Semaphore has no counterpart.
3. **`progressive_current` could overshoot `end_pct` due to floating-point rounding** (`crates/semaffore-eval/src/engine.rs`): clamping only to `[0, 100_000]` allowed `elapsed * ((end_pct - initial_pct) / total) + initial_pct` to exceed `end_pct` (for example `initial = 0`, `end = 1.013`, window `100_000_000 s`, `now = end - 1 ns` yielded `1013.0 > 1012.9999999999999`, serving `new` just before the end date while the end date served `old`). Fixed by clamping to `[min(initial_pct, end_pct), max(initial_pct, end_pct)]` within `[0, 100_000]`. Regression row: `progressive_rollout_does_not_overshoot_end_percentage::case_1_overshoot_at_1013`. Go's `modules/core/flagdef/rule.go` (`getVariationFromProgressiveRollout`) has the same formula and fault and clamps to `[0, 100_000]` only, so the two relays now answer differently here: Go serves `new`, this relay `old`. The difference is recorded in the user guide's differences page and in `KNOWN_DIFFERENCES`. With an endpoint that is not finite, the endpoint clamp is left out.

## Notes on bounds

- `retry_wait_never_exceeds_cap_or_zero` uses whole seconds in `1..=2^30` s because CBMC spends minutes bit-blasting repeated 128-bit/32-bit divisions inside `Duration::as_millis()` for arbitrary nanoseconds. `retry_due_never_not_armed` separately covers the full `u64` millisecond and `Duration` domains. Sub-millisecond non-zero waits (`0 < d < 1 ms`) truncate to `0` ms via `Duration::as_millis()`.
- `progressive_interpolation_bounds` uses representative boundary windows and percentages because two symbolic `f64` endpoints through `f64` division and multiplication exceeded 3 minutes in CBMC; `progressive_seconds_positive_and_finite` covers all `i128` pairs and `progressive_clamp_bounds` covers all valid `f64` endpoints of a rising ramp (`end >= initial`; no harness covers a descending ramp) and non-NaN `current`.
- `go_exponent_sign_insert_no_panic` checks ASCII slices up to 6 bytes because `format!("{value:e}")` produces ASCII; `core::fmt::float` itself is not symbolically checked.
