---
name: Bug report
about: Something isn't working as expected
title: ""
labels: bug
assignees: ""
---

**Describe the bug**

A clear and concise description of what the bug is.

**To reproduce**

Steps to reproduce the behavior:

1. ...
2. ...

```sh
# command or HTTP request, e.g.
curl -XPOST 'localhost:7070/v1/ns/users/ids?count=3'
```

**Expected behavior**

What you expected to happen.

**Actual behavior**

What actually happened. Include the full error/response if relevant.

**Environment**

- quorid version / commit:
- backend (`memory`, `file`, or `raft`):
- OS / arch:
- for `raft`: node count, topology, `--timeout`, and whether it reproduces with a single node:
- `RUST_LOG` level and relevant logs (redact secrets):

**Additional context**

Any other context, logs, or screenshots.
