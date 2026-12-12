# Contributing to quorid

Thanks for taking the time to improve quorid! This document explains how to set
up a development environment, run the checks, and submit a change.

## Code of conduct

Be respectful and constructive. Please see
[CODE_OF_CONDUCT](CODE_OF_CONDUCT.md).

## Building and testing

quorid is a Rust workspace: the root crate plus the dependency-free `xtask`
automation crate. You need a recent stable Rust toolchain — the crate declares
`rust-version = 1.89` and uses edition 2024.

```sh
cargo test --workspace        # unit, integration, and CLI tests
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
cargo coverage                # tests + coverage report; fails below 100% lines/regions
```

`cargo coverage` is the same gate CI runs. CI pins the coverage job to a specific
toolchain because coverage of macro-generated code can differ between compiler
versions; see `.github/workflows/ci.yml`. If you add code, add tests: CI gates line and
region coverage at 100%, and the project also aims to keep function coverage at
100%.

## What to expect in a pull request

- One logical change per pull request, with a clear title and description.
- Link any related issue.
- Update documentation (README, doc comments) when behavior or flags change.
- Add or adjust tests for the change, including error paths where relevant.
- Make sure `cargo fmt`, `clippy -D warnings`, and `cargo coverage` pass locally.

### Commit style

Use short, imperative, present-tense subjects (e.g. "Add --timeout to the raft
backend"), and explain the *why* in the body when it is not obvious. Keep
commits focused; it is fine to squash before merging.

## Reporting bugs

Open a bug report using the bug report template. Include:

- quorid version and backend (`memory`, `file`, or `raft`)
- the command or HTTP request that triggers it
- expected vs. actual behavior
- relevant logs (`RUST_LOG=debug` or higher)
- platform/OS, and for `raft` the cluster size and topology

For security issues, do **not** open a public issue. See
[SECURITY](SECURITY.md).

## Adding a backend

`Backend` in `src/backend/mod.rs` is the extension point. Read the contract
there and the `RaftBackend` reference implementation in `src/backend/raft.rs`,
and see the "Writing a backend" section of the README. Note that a failed
`execute` may still have been applied; for IDs that is fine, but match callers
to their own log entry with a unique tag, not the log index.

## Notes

- The `raft` backend depends on LumenDB through a git dependency
  (`Cargo.lock` pins the commit), so `cargo publish` to crates.io is not
  supported; this is a repository, not a published-crate workflow.
- The Raft transport has no authentication or encryption: run it on a trusted
  network (see the README).
