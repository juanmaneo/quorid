# Security Policy

## Supported versions

| Version        | Supported |
| -------------- | --------- |
| latest release | ✅        |
| older releases | ❌        |

Please use the latest release. quorid is pre-1.0 (currently 0.2.0), so
functionality may change between releases; report issues against the current
version.

## Reporting a vulnerability

Please do **not** open a public issue for a security problem.

- Use GitHub's private vulnerability reporting: the **Security** tab →
  **Report a vulnerability** (this requires private vulnerability reporting to
  be enabled in the repository settings), or
- Contact the maintainer privately (@juanmaneo on GitHub).

Include as much detail as you can: affected version and backend, reproduction
steps, impact, and any suggested fix. We will acknowledge and work with you on
a fix and a public disclosure timeline. Please give us a reasonable opportunity
to remediate before disclosing publicly.

## Scope and known limitations

- The Raft transport has no authentication or encryption. Run a `raft` cluster
  only on a trusted network or behind your own TLS/mTLS boundary; do not expose
  it directly to the internet (documented in the README).
- The `raft` backend pulls LumenDB through a git dependency; keep it pinned and
  watch that upstream for security fixes.
- quorid hands out IDs and does not authenticate clients. Treat ID reservation
  as an availability/resource concern and rate-limit at your edge if needed.

## Out of scope

- Reports about missing features or general bug reports (use a normal issue).
- Vulnerabilities in third-party dependencies unless they affect quorid in a
  meaningful way; still report them so we can track the dependency.
