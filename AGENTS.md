# FlowLog Contributor Guide

Guidance for contributors and AI coding agents working on FlowLog.

## Branches and releases

Target development PRs at `main`. See `docs/dev/releases.md` for branch,
merge, and release conventions.

## Writing code

Read the guide for the area you are changing:

- `docs/dev/comments.md`: comment and rustdoc style. Read it before writing
  or editing comments, docs, or any prose inside source files.
- `docs/dev/code.md`: code-shaping conventions (Display vs Debug, exhaustive
  matches, when a helper earns existence).
- `docs/dev/api.md`: API shape (signatures, types, traits, naming,
  attributes). Read it before adding or changing a public item.
- `docs/dev/testing.md`: unit test style. Read it before writing or editing
  tests.
- `docs/dev/errors.md`: error handling conventions. Read it before adding
  error paths, panics, or assertions.

## Running tests

`tests/README.md` covers the local correctness suites (unit tests, fixture
diffs, the every-epoch oracle, and the Souffle oracle) and how to run each.
Read it before running or adding end-to-end tests.

## CI

Every change must pass CI before it can merge:

- **PR labels**: every PR must have at least one label; any label qualifies.
- **DCO**: sign off each commit (`git commit -s`, which adds a
  `Signed-off-by:` line).
- **rustfmt**: `cargo +nightly fmt --all --check` (formatting runs on nightly).
- **clippy**:
  `cargo clippy --workspace --all-targets --all-features -- -D warnings`.
- **rustdoc**: `cargo doc --workspace --no-deps` three times: with
  `--all-features --document-private-items`, and with and without
  `--all-features`, under `RUSTDOCFLAGS="-D warnings"`.
- **tests**: `cargo test` plus the end-to-end fixture suite and the
  every-epoch oracle (see `tests/README.md`).
- Also gated: `cargo-deny` (licenses and advisories), `cargo-shear` (unused
  dependencies), `typos` (spelling), and `taplo` (TOML format and lint).
