# 0020 — Package signing

- Status: Accepted · 2026-12-27
- Refines: [0007](0007-core-contracts-revision.md) (D7, trust model)
- Related: [0012](0012-plugin-distribution.md) (D4)

## Context
`FR-PKG-3` asks for artifact signing, "Sigstore/cosign or ed25519" ([#210](https://github.com/bighands2304/mallops/issues/210)). The store already detects a modified artifact, but anyone who can write to the store can add another one. [ADR-0012](0012-plugin-distribution.md) D4 decides signing for plugins only and leaves packages open. The server and the edge device must be able to check a package offline.

## Decision

### D1 — Scheme
ed25519 with a static key pair, fully offline. Sigstore keyless is deferred to a separate issue: it needs the network and the `sigstore` crate.

### D2 — Signed message
The message is `mallops.artifact-signature.v1\n` followed by the textual `ArtifactId`. Only `package` artifacts can be signed; any other kind is an error.

### D3 — Where signatures live
In the store metadata, one file per key: `signatures/<id-hex>/<key-id>.json` = `{schema_version, alg, signature}`, with the signature in hex. `key_id` is the BLAKE3 hex of the raw public key. The verifier reads the file of each trusted key directly. A signature that cannot be read, or has an unexpected `alg` or version, is not valid, but does not block the other keys. Signatures are never written into `manifest.json`.

### D4 — Who signs
Only `mallops sign [PACKAGE] --key-secret NAME`. `PACKAGE` takes the same references as `serve`; the key is a PKCS#8 PEM read from `MALLOPS_SECRET_<NAME>`. The command verifies the integrity of the package and prints the resolved reference, the id, the flavor and the key id. The store must be trusted at signing time: sign right after `mallops run`, before the store is copied or shared. `std/package` has no `sign:` option, because the block does not know the id, which is created when the runtime commits the output.

### D5 — Policy
`ServeOptions.require_signature` is checked in `LoadedState::load` before the package is downloaded or deserialized, and therefore also on every `SIGHUP` reload. It is set by `--require-signature FILE`, a PEM file with one or more public keys; one valid signature is enough, which allows key rotation. An empty file, a key that is not ed25519, or a PEM section other than `PUBLIC KEY` is an error at startup.

The policy has a shape that plugins ([#216](https://github.com/bighands2304/mallops/issues/216)) will reuse: `key: <PEM file>` (the flag), with `keyless: {identity, issuer}` reserved. The algorithm comes from the type of the key, so P-256 cosign keys can be added with #216.

### D6 — `Package::load` checks the copy it reads
`Package::load` no longer calls `store.verify`: it calls `get` and `fetch`, then recomputes the `ArtifactId` of the materialized copy with the same `Manifest` before reading `package.json`; a different id is `StoreError::Corrupted`. The package is hashed once, on the files that are then loaded: there is no time-of-check to time-of-use window and one read less. `store.verify` is still what `mallops sign` and `mallops store verify` use. `mallops-core` gains `ArtifactId::compute_from_dir`: additive, no cryptographic signatures in the core, streaming hashes, called in `spawn_blocking`.

### D7 — Limits
- A signature authenticates the package, not the pointer to it: whoever can write to the store can make the server load another package signed with the same key, older or of another model. Remedies: serve an explicit id, or use one key per model or environment.
- Removing a trusted key needs a restart. Deleting a signature is not a revocation.
- `std/deploy.*` start servers without a policy: inside the DAG the package is not signed yet. A policy in YAML comes with #216.
- Flavors that execute code still need `--trust-unsafe-flavors`.

### Dependencies
`mallops-std` depends directly on `ring` 0.17 (`dep:ring`, behind its `signing` feature), already in the lockfile and compiled in every build, edge included, through rustls. PEM parsing comes from `rustls::pki_types`. No new crate is added to the build.

## Alternatives considered
- **Sigstore keyless now.** Rejected (D1): verification needs the trust root and signing needs an OIDC identity and the network, and an edge device must work offline.
- **A `sign:` option in `std/package`.** Rejected (D4): the block runs before the id exists.
- **The signature inside `manifest.json`.** Rejected (D3): the manifest is part of the `ArtifactId`, so signing would change the id of what was signed.

## Consequences
- Signing is a manual step after `mallops run`; copies of a store must include `signatures/`.
- `mallops gc` removes the signatures of the artifacts it deletes.
- #216 stays open and reuses the policy shape of D5.
