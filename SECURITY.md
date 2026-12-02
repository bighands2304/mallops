# Security policy

## Supported versions

Only the latest minor release receives security fixes until 1.0.

## Scope

The full trust boundaries and hardening recommendations are documented in the [Security & trust model](https://bighands2304.github.io/mallops/latest/security/) (`docs/security.md`, aligned with [ADR-0007 D7](docs/adr/0007-core-contracts-revision.md)).

### In scope

- **Store and path integrity:** bypassing `ArtifactId` or `RelPath` validation, path traversal, symlink escape, or mutating read-only artifacts in `ArtifactStore`.
- **Non-execution guarantees:** `mallops validate`, `mallops graph`, or `mallops store verify` executing user code or spawning external processes.
- **Secret isolation:** `${secret:NAME}` values leaking into `Context.config`, `config.json`, cache keys, logs, or lineage sinks.
- **Trust gates:** bypassing `--trust-unsafe-flavors` to load code-executing model flavors in `mallops serve`.
- **HTTP serving hardening:** authentication bypass on `--auth-token-secret`, body-limit or timeout bypasses, or echoing/logging request or response bodies.

### Out of scope

- Arbitrary code executed by a trusted `mallops.yaml` during `mallops run` (native Rust blocks and `std/external` commands run with host privileges by design).
- Code execution inside model artifacts (e.g. `sklearn-pickle`) when `--trust-unsafe-flavors` is explicitly enabled by the operator.
- Missing TLS or network-layer DoS protection when `mallops serve` is exposed directly to untrusted networks without a reverse proxy.
- Vulnerabilities solely in third-party Python/ML libraries or external user scripts.

## Reporting a vulnerability

Do **not** open a public issue or pull request. Report vulnerabilities privately using GitHub's [private vulnerability reporting](https://github.com/bighands2304/mallops/security/advisories/new) (GitHub Security Advisories).

Include a clear description of the issue, affected versions, reproduction steps or proof of concept, and potential impact.

## Disclosure timeline and GHSA / CVE process

1. **Acknowledgement:** within **72 hours** of receiving the report.
2. **Triage and remediation:** maintainers reproduce and validate the report in a private GitHub Security Advisory (GHSA), develop and test the fix in a private temporary fork, and share an expected release date with the reporter.
3. **CVE assignment:** for confirmed vulnerabilities affecting a released version, maintainers request a CVE identifier through GitHub's GHSA workflow.
4. **Coordinated disclosure:** fixes are shipped in a new release together with the published GHSA. We follow a **90-day coordinated disclosure timeline** from the initial report (adjustable by mutual agreement if a fix requires more time or is already being actively exploited).
