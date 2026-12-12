# Accessibility statement

quorid is a command-line tool and HTTP API that hands out IDs; it has no web
user interface. This statement covers the accessibility of the tool and its
documentation for the people who build and operate it.

## Supported environments

- Platforms: Linux and macOS (what CI tests). Windows is not tested; it may work
  for the `memory`/`file` backends, but please report issues rather than
  assuming support.
- Toolchain: a recent stable Rust toolchain (the crate requires Rust 1.89+ and
  edition 2024).
- Interfaces: a CLI (`quorid encode`/`decode`/`serve`) and a JSON HTTP API.
  Responses are JSON text, and IDs are JSON strings, not numbers.

## Known limitations

- The Raft transport is plain TCP with no authentication or encryption; it is
  intended for trusted networks. This is a security/operational limitation, but
  it affects who can safely run a cluster.
- There is no graphical interface, so there is no browser/UI accessibility
  surface to assess.

## Reporting barriers

If you use quorid and encounter a barrier — for example, a feature that is
unusable with your platform, input method, or tooling, or documentation you
cannot follow — open an issue (or contact the maintainer privately) describing
what you tried and what happened. Accessibility feedback is welcome and will be
treated like any other bug report.
