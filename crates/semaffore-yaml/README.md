# semaffore-yaml

Safe pull parser over `libyaml-rs`, isolating every `unsafe` call in the workspace behind an owned, value-only API.

## Dependency boundary

- **Depends on**: `libyaml-rs = "=0.3.0"` (patched in the root `Cargo.toml` to the pinned `BlackbirdWorks/libyaml-rs` fork with the O(1)-amortized `simple_keys` scanner fix).
- **Depended on by**: `semaffore-config`.
- **Excludes**: document schemas, serde deserialization, store/HTTP clients, async runtime.

## Architecture diagram

```mermaid
flowchart LR
  Input["YAML bytes (&str / &[u8])"] --> LibYaml["libyaml-rs C-derived API (unsafe boundary)"]
  LibYaml --> Parser["Parser (owned events, tags, styles, marks)"]
  LibYaml --> Tokens["Tokens (TokenKind, Mark, TokenFault)"]
  Parser --> Config["semaffore-config"]
  Tokens --> Config
```

## Architecture decisions & module map

- **Single `unsafe` boundary**: the workspace sets `unsafe_code = "forbid"`; `semaffore-yaml` is the only crate allowed `unsafe_code = "deny"`, with an explicit `#[expect(...)]` and `SAFETY:` comment on every call.
- **No borrowed C pointers escape**: every event, mark, and scalar is copied into owned Rust values inside the crate before returning to callers.
- **Why not `yaml_serde` alone**: `yaml_serde` drops YAML scalar tag, style, and raw text, which `semaffore-config` needs to match Go `yaml.v3` scalar resolution in Semaphore flag files. `Tokens` also exposes scanner-level `BlockEnd` / `StreamEnd` / `Other` tokens and positions for rule token counting and error locations.
- **Redacted fault reporting**: `TokenFault` carries a fixed static problem string and optional `Mark` — never document text or values.

| Module | Responsibility |
| --- | --- |
| `src/lib.rs` | Public types (`TokenKind`, `Token`, `TokenFault`, `Mark`) and re-exports |
| `src/parser.rs` | `Parser` and `Tokens` wrappers over `libyaml-rs` |

## Differences from Semaphore

- Semaphore parses YAML directly with Go's pure-Go `yaml.v3` (itself a port of `libyaml`). This crate wraps `libyaml-rs` to retain the same scalar tags, styles, and scanner marks in Rust.

## Testing & links

- Integration tests: `tests/parser.rs`, `tests/tokens.rs`.
- Fuzzing of YAML documents runs through `semaffore-config` and `fuzz/`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
