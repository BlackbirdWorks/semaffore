# semaffore-rules

Pure targeting query language parser/evaluator, JSON Logic compiler/evaluator with execution budgets, and in-process segment inliner.

## Dependency boundary

- **Depends on**: no other workspace library crates.
- **Depended on by**: `semaffore-config`, `semaffore-eval`, `semaffore-core`, `semaffore-http`.
- **Excludes**: YAML/JSON I/O, HTTP, store clients, async runtime, clocks. Segment membership is supplied by the consumer through the `SegmentLookup` trait.

## Architecture diagram

```mermaid
flowchart TB
  Text["Rule text (query or JSON Logic)"] --> Parse["parse.rs / jsonlogic/compile.rs"]
  Limits["limits.rs (size, nesting, tokens, nodes, segments)"] --> Parse
  Parse --> Tree["Typed AST (Query / JsonLogic)"]
  Tree --> Eval["eval.rs / jsonlogic/evaluate.rs"]
  Context["EvalContext"] --> Eval
  Lookup["SegmentLookup trait (consumer port)"] --> Eval
  Budget["jsonlogic/budget.rs (steps & value bytes)"] --> Eval
  Tree --> Inline["inline.rs (inline_segments)"]
  Eval --> Result["Evaluated / Match / EvalError"]
  Inline --> Rewritten["Inlined rule or NotWritable"]
```

## Architecture decisions & module map

- **Compile once, evaluate read-only**: rules parse into immutable typed trees (`Query`, `JsonLogic`) shared across evaluations.
- **Missing or mismatched attributes return false**: comparison errors evaluate to `false` rather than failing the request, matching Semaphore.
- **Small consumer trait**: `SegmentLookup` belongs here so evaluation stays decoupled from Valkey, caches, or snapshot maps.
- **Bounded JSON Logic execution**: JSON Logic enforces runtime step and allocation budgets to protect against pathological rules; a step is one element read/produced or 64 bytes of text.
- **In-process segment inlining (`inline_segments`)**: rewrites `segment("name")` terms into literal member lists only when safe to serialize. It refuses:
  - static segments containing numeric-looking members (for example `"42"`),
  - members containing control, format, or line-separator characters, or quotes/backslashes,
  - segments referenced through nested attributes (such as `user.id in segment("s")`),
  - segments used inside JSON Logic rules.

### Load and evaluation limits

| Limit | Query language | JSON Logic |
| --- | --- | --- |
| Length | 8 MiB | 1 MiB |
| Nesting | 200 levels | 64 levels |
| Size | 100,000 tokens, 500,000 list elements | 10,000 nodes, 4x text length |
| Attribute path | 32 names | — |
| `segment()` terms | 32 | 32 |
| Work per evaluation | unbounded (matches Semaphore) | 100,000 steps |
| Values made per evaluation | — | 16 MiB |

Values over 16 MiB requested at once are refused before allocation. Evaluations reaching 10,000 steps or JSON Logic rules with 1,000+ nodes are flagged as costly by callers (`semaffore-eval` / `semaffore-core`).

| Module | Responsibility |
| --- | --- |
| `src/parse.rs`, `src/ast.rs` | Query language parser and typed AST (`CompareOp`, `Link`, `Literal`, `Needle`, `Node`, `Path`, `Query`, `SegmentTerm`); a `co` literal is held as a `memchr` searcher, made once |
| `src/eval.rs`, `src/context.rs`, `src/fold.rs` | Query evaluation, `EvalContext`, `SegmentLookup`, constant folding |
| `src/jsonlogic/` | `compile.rs`, `evaluate.rs`, `budget.rs`, `value.rs` |
| `src/inline.rs` | `inline_segments`, `is_writable`, `MemberList`, `NotWritable` |
| `src/limits.rs` | Static load limits (`Limit`, `LimitError`) |
| `src/num.rs`, `src/numbers.rs`, `src/graphic.rs`, `src/trim.rs` | Go-parity numeric, Unicode graphic, and trimming semantics; versions are read by the `semver` crate |

## Differences from Semaphore

- Enforces explicit JSON Logic runtime step (100,000) and value-size (16 MiB) budgets and reports costly-rule step/node counts; query language step execution remains unbounded as in Semaphore.
- Refuses unsafe inlining cases listed above when producing rules for in-process evaluation.
- A version whose pre-release has a number of 2^64 or more is read (the `semver` crate keeps it as text); the Go relay refuses it.

## Testing & links

- Integration & differential tests: `tests/eval/chains.rs`, `tests/limits.rs`, `tests/fold.rs`, `tests/eval/fuzz_props.rs`, `tests/eval/go_corpus_rows.rs`, `tests/eval/go_number_rows.rs`, `tests/eval/go_rows.rs`, `tests/eval/golden_seeds.rs`, `tests/inline.rs`, `tests/jsonlogic/jsonlogic.rs`, `tests/jsonlogic/corpus.rs`, `tests/jsonlogic/differential.rs`, `tests/jsonlogic/generated.rs`, `tests/parse.rs`, `tests/ast/segment_subjects.rs`, `tests/query/` (the `Query` tables). One table per public item also in `tests/context.rs`, `tests/version.rs` (version rules), `tests/graphic.rs`, `tests/numbers.rs`, `tests/num.rs`, `tests/ast/lists.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md#limits-of-a-targeting-rule) · [docs/dev/README.md](../../docs/dev/README.md).
