# 0012 — Plugin distribution via OCI registries

- Status: Proposed · 2026-12-13
- Refines: [0003](0003-plugins-wasm-and-grpc.md)
- Related: [0007](0007-core-contracts-revision.md) D2, D7 (trust model), D8; [0006](0006-store-and-lineage-contracts.md); `FR-PKG-3` (signing), `FR-EDG-2` (offline edge), `FR-EDG-5` (fleet deploy) in the [SPEC](../SPEC.md)

## Context

SPEC §8 left open how plugins are discovered and distributed (issue `#127`). ADR-0003 defines three plugin kinds: native Rust crates, WASM components (`#122`) and external processes, including long-lived gRPC workers (`#123`). The runtimes arrive in v0.3. The `use:` syntax and the dynamic resolver hook belong to the ADR of `#122`. SPEC §5 reserves `wasm:` and `grpc:` for them. Any distribution scheme must keep the trust model of ADR-0007 D7. It must work offline and on edge devices (`FR-EDG-2`, `FR-EDG-5`), and it must keep network and signing code out of `mallops-core` (ADR-0007 D2, `NFR-7`).

## Decision

### D1 — WASM components: OCI registries, standard layout

WASM components are distributed through OCI registries, following the OCI Image and Distribution Specs v1.1: an image manifest identified by its config media type (or `artifactType`), plus `subject` and the Referrers API to attach signatures. The artifact uses the CNCF TAG Runtime Wasm OCI artifact layout: config `application/vnd.wasm.config.v0+json` and one `application/wasm` layer. This is the layout `wkg` (wasm-pkg-tools) reads and writes. mallops defines no media types of its own. ORAS is a tool for pushing and copying such artifacts, not a format. The mallops block WIT world can be published as a WIT package the same way. There is no central discovery index: if discovery is needed later, a namespace → registry mapping in the style of `wkg` (user config plus `/.well-known/wasm-pkg/registry.json`) covers it.

A reference has this general form: `wasm:oci://ghcr.io/org/block@sha256:<digest>`. This form is only a hint: the `use:` grammar and the resolver are decided in the ADR of `#122`.

### D2 — gRPC plugins: container image or user install

mallops does not download native binaries over OCI. A gRPC plugin ships as a container image, or the user installs it with their language's tooling (`pip`, `cargo install`, …). mallops then connects to a running endpoint or starts a configured command (`#123`). Pull, platform selection and image signatures stay with the container tooling.

### D3 — Native Rust blocks: crates.io

Native blocks are ordinary crates on crates.io (or any Cargo registry) and are registered explicitly (ADR-0007 D8). There is no central index of native blocks.

### D4 — Trust and signing

- **Distribution does not change the trust model (ADR-0007 D7).** A downloaded WASM component still runs in the sandbox. A gRPC plugin, or any process mallops starts, is trusted host code, like `command:` in `std/external`.
- **Digest pin is mandatory.** A remote plugin in `mallops.yaml` must be pinned by digest (`@sha256:…`). A bare tag is a validation error. A tag becomes a digest only through an explicit command that writes the digest into `mallops.yaml` (indicative name: `mallops plugin pin`, v0.3), never during `run`.
- **`validate` and `graph` stay offline.** They never touch the network and never execute plugins. If a referenced plugin is not in the local cache, they fail with a clear error naming the command that fetches it.
- **Signature verification is opt-in**, through a policy in configuration. It supports two modes: Sigstore keyless (OIDC identity plus issuer, verified online against the Sigstore trust root), and a static cosign key pair for edge and offline use. With a policy set, an unsigned plugin or one that fails verification is refused before it runs.
- **Scope.** This decision covers plugins only. It does not fix the signing scheme for packages (`FR-PKG-3`, "Sigstore/cosign or ed25519"), which keeps its own decision.

### D5 — Offline and edge

An air-gapped device receives plugins as an OCI image layout on disk (`oci-layout`, `index.json`, `blobs/sha256/`) or through a local registry mirror. The copy must include referrers (for example `oras copy -r`), so that signatures travel with the component. The device holds the static public key in advance (D4). Registry support for the Referrers API, including GHCR, is to be verified in `#122`. Where it is missing, the OCI 1.1 referrers tag schema (`sha256-<digest>`) applies; signatures stored with cosign's legacy `sha256-<digest>.sig` tags are not referrers and need an explicit copy (`cosign copy`).

### D6 — Cache identity and location

The block cache key uses the BLAKE3 hash of the component bytes, the same value for `wasm:<path>` and for an OCI pull. The OCI digest only identifies the transport, so a local file and the same component pulled from a registry share cache entries. Downloaded plugins live in a per-user cache directory, not in the artifact store: the store holds pipeline artifacts only (ADR-0006).

## Alternatives considered

- **crates.io-style index (sparse index, RFC 2789).** It has no artifact signatures: Trusted Publishing (used since `#73`) authenticates the publisher but does not sign the package. A custom index would need hosting, and the format is designed for Rust sources, not for WASM components or per-platform binaries.
- **warg (Bytecode Alliance registry protocol, used by wa.dev).** Its reference implementation still exists, and `wkg` can talk to warg registries. However, as far as we can tell, active Bytecode Alliance packaging work now targets OCI in wasm-pkg-tools. Choosing OCI keeps us on the path the WASM ecosystem tools (`wkg`, wasmCloud, Spin) already support. If warg gains traction again, `wkg`'s registry mapping can reach it without changing this decision.
- **Native gRPC binaries as multi-platform OCI artifacts.** Rejected (D2). It would make mallops a package manager for executables, with an os/arch matrix and mandatory signature checks. Container images and language package managers already do that job.

## Consequences

- Implementation is v0.3 and out of scope here. The `use:` grammar and resolver are decided in the ADR of `#122`, which takes the reference form in D1 as input.
- The OCI client (`oci-client`, `oci-wasm` / `wasm-pkg-client`) and `sigstore` never enter `mallops-core`. They live behind features in `mallops-cli` or `mallops-std`, and adding them needs approval like any dependency.
- `#119` (`format: oci`, package push) shares one OCI client and the same image-layout handling. Model distribution as OCI artifacts (for example CNCF ModelPack) is out of scope.
- Pipelines that use remote plugins need a fetch or pin step before an offline `validate`. In exchange, every run is reproducible from the digest.
