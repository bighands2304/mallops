# 0013 — Artifact delete, list and create-only metadata writes

- Status: Accepted · 2026-12-14
- Refines: [0006](0006-store-and-lineage-contracts.md), [0007](0007-core-contracts-revision.md) D3
- Closes: [0011](0011-model-registry.md) D5 (single-writer limit)
- Related: `FR-STO-2`, `FR-STO-5` in the [SPEC](../SPEC.md); issues `#120` (this change), `#130` (`mallops gc`)

## Context

Garbage collection (`FR-STO-5`, `#130`) needs two things the `ArtifactStore` contract lacks: enumerate the stored artifacts with their age, and remove one. The contract says an artifact is immutable (ADR-0007 D3), so removal must be defined without weakening that. ADR-0011 D5 also left the model registry with a single-writer limit because metadata had no compare-and-swap (CAS): the "key must not exist" check of `register` is not atomic. Both are trait changes, so they are decided together.

## Decision

### D1 — `list`

`fn list(&self) -> BoxFuture<'_, Result<Vec<(ArtifactId, SystemTime)>, Error>>` returns only committed artifacts (those for which `exists` is true), sorted by id. The time is the write time: the mtime of `artifacts/<id>` on `LocalStore`, the `last_modified` of `manifest.json` on `ObjectArtifactStore`, the insertion time on `MemoryStore`. A deduplicated `put` does not refresh it. Metadata entries are not listed.

On `ObjectArtifactStore` the listing is one delimiter listing of `artifacts/` plus one `HEAD` of the manifest per id (N+1 requests): no new dependency or feature. A prefix without a manifest is an uncommitted `put` and is skipped.

### D2 — `delete`

`fn delete(&self, id: &ArtifactId) -> BoxFuture<'_, Result<(), Error>>` removes the whole artifact. It is idempotent (an absent id, or two racing deletes of one id, are `Ok`) and never mutates bytes in place. `exists` turns false before any payload goes:

- `LocalStore`: make only `artifacts/<id>` writable (a `0555` directory cannot be moved, since moving updates its `..` entry), rename it into a fresh `.tmp/del-*/a` trash, then remove the trash best-effort. A rename `NotFound` is a racing delete (`Ok`); any other error restores `0555` and fails.
- `ObjectArtifactStore`: delete `manifest.json` (the commit) first, then every key under `artifacts/<id>/` (not only the expected payload keys, so a corrupted artifact can be removed too). A `NotFound` from the backend is `Ok`.
- `MemoryStore`: remove the entry.

### D3 — Defaults and `StoreError::Unsupported`

`list` and `delete` have trait defaults that return the new `StoreError::Unsupported(&'static str)` (the enum is `non_exhaustive`), so third-party stores keep compiling. The conformance suite (`check_store`) now tests `list`, `delete` and `put_meta_if_absent` (with concurrent writers, on a multi-threaded runtime), so a store that runs it must implement them.

### D4 — Immutability

An artifact is never modified; it can only be removed whole by `delete`, which is what garbage collection uses. `.tmp/` on `LocalStore` is both the staging area of writes and the trash of `delete`.

### D5 — `put_meta_if_absent` (create-only CAS)

`fn put_meta_if_absent(&self, key: &RelPath, data: &[u8]) -> BoxFuture<'_, Result<bool, Error>>` writes only if `key` is absent: `true` = written, `false` = the key existed (its bytes unchanged). Of concurrent writers on one key exactly one gets `true`. The prefix-conflict rule of `put_meta` applies (`Error::InvalidPath`).

- `LocalStore`: stage the bytes in `.tmp`, publish with `hard_link` (fails atomically with `AlreadyExists`), drop the staged file.
- `MemoryStore`: check and insert under the write lock.
- `ObjectArtifactStore`: `put_opts` with `PutMode::Create` (`AlreadyExists` or `Precondition` = `false`, `NotImplemented` = `StoreError::Unsupported`). With `object_store` 0.14 and the current builder config this is supported on S3 (`If-None-Match: *`, the default `ETagMatch` conditional-put mode; `AWS_CONDITIONAL_PUT=disabled` turns it off), GCS (`x-goog-if-generation-match: 0`) and Azure (`If-None-Match: *`). The prefix-conflict check stays check-then-write, as for `put_meta`.
- Default: a non-atomic `get_meta` + `put_meta`, correct only with a single writer.

This is the CAS that ADR-0011 D5 waited for; the registry adopts it in the same change (`register` writes each version with it).

## Concurrency contract

- `delete` is not safe concurrently with a `put` or `fetch` of the same id. Garbage collection must run while no run writes to the same store (or prefix).
- A grace period on the write time protects recently written artifacts only. It does not cover a deduplicated `put` of an old artifact (its time is not refreshed) nor a cache hit (the runtime saw `exists`, then the artifact is deleted before `fetch`).
- On `ObjectArtifactStore`, `delete` racing a `put` of the same id can leave a committed but incomplete artifact: `put` saw no manifest, uploads the payload, `delete` removes it, `put` writes the manifest. `exists` is then true and `fetch` / `verify` report `Corrupted` until it is deleted again.
- On Windows, the rename of `LocalStore::delete` fails while a `fetch` holds handles inside the artifact directory.

## Garbage invisible to `list`

Some leftovers are not artifacts and never appear in `list`: payload keys without a manifest on `ObjectArtifactStore` (an interrupted `put` or `delete`), and `.tmp/stage-*` (an interrupted `put`), `.tmp/del-*` (an interrupted `delete`) and `.tmp/meta-*` (an interrupted metadata write) on `LocalStore`. Their directories may be read-only, so a plain `rm -rf` can fail. Cleaning them is part of `#130`.

## Alternatives considered

- **Mark-and-sweep inside the store (a `gc` method).** Rejected: the roots (retained runs, registry, `runs/latest.json`) are runtime and CLI concepts; the store only offers the primitives (ADR-0006).
- **Delete payload first on `ObjectArtifactStore`.** Rejected: an interrupted delete would leave a committed artifact with missing files. Manifest first leaves only uncommitted garbage.
- **Full CAS (`put_meta_if_version`).** Not needed: registry versions and stage transitions are append-only, so create-only covers them.

## Consequences

- `ArtifactStore` gains three methods with defaults; existing implementors compile unchanged. `mallops-core` dependencies are unchanged.
- `#130` builds `mallops gc` on `list` + `delete`, and must address the concurrency contract (e.g. a lock taken by `run` and `gc` on `LocalStore`) and the garbage invisible to `list`.
- The registry (`mallops_core::models`) drops the single-writer limit of ADR-0011 D5: `register` uses `put_meta_if_absent`.
