# Security Policy

## Supported Version

The current supported release line is **`0.3.x`**. Earlier internal development
milestones are not supported public release lines.

Security fixes are applied to the current supported line where practical. See
[ROADMAP.md](ROADMAP.md) for planned features and [CHANGELOG.md](CHANGELOG.md)
for release-specific changes.

## Report a Vulnerability

Please report suspected vulnerabilities privately through the repository's
GitHub security advisory process:

- [Open a private security advisory](https://github.com/rust-actor-framework/rust-actor-framework/security/advisories/new)
- If private vulnerability reporting is unavailable, contact the repository
  maintainer through the contact information on their GitHub profile.

Do not open a public issue for an unpatched vulnerability, sensitive crash
artifact, credential, or working exploit.

Include where possible:

- The affected version, commit, Cargo features, and platform.
- A minimal reproduction or proof of concept.
- Expected and actual security behavior.
- Potential impact and any suggested mitigation.
- Whether the issue may already be publicly known.

Remove credentials, private keys, customer data, internal hostnames, and other
unrelated sensitive information from reports.

## Response Process

The maintainer will review the report, reproduce the issue where possible, and
coordinate a fix and disclosure timeline with the reporter. A report may remain
private while a fix, regression tests, release, and advisory are prepared.

Please allow a reasonable remediation period before public disclosure. If the
report is not a vulnerability, the maintainer may recommend converting it into
an ordinary public issue.

## Security-Sensitive Areas

Extra review is required for changes involving:

- Unsafe code, pointer lifetimes, aliasing, and memory reclamation.
- Concurrent atomics and wakeup protocols.
- Untrusted frame, collection, nesting, and codec input.
- TLS, certificate validation, identity, and mTLS configuration.
- Private actor exports, remote response routing, and proxy generations.
- Multi-hop relay trust boundaries.
- Resource quotas, backpressure, shutdown, and remote-spawn cleanup.

Use the existing tests, Miri/Loom validation, fuzzing, and release checks that
apply to the affected area.
