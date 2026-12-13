# 0011 — Model registry on the artifact store

- Status: Accepted · 2026-12-13
- Refines: [0006](0006-store-and-lineage-contracts.md), [0007](0007-core-contracts-revision.md)

## Context

`FR-VER-1`, `FR-VER-2` and `FR-DEP-3` (issue `#115`) need a registry: name → versions → stages, a link from each version to the run that produced it, and a one-command rollback. The store contract has no compare-and-swap (CAS) and no listing order beyond bytewise (`list_meta`); `Timestamp` is serialize-only; `ArtifactStore` must not change for this feature.

## Decision

### D1 — Public `mallops_core::models` module, no trait change

Free functions over `&dyn ArtifactStore` (`register`, `promote`, `load`, `list`; `Model::resolve(selector)` for `#128`). The registry is built only on `put_meta` / `get_meta` / `list_meta`, adds no dependency, and is not a block (ADR-0006). No ML type appears in the signatures (ADR-0004).

### D2 — Layout: immutable versions, append-only stage transitions

- `registry/<model>/<n>.json` = `{"v":1,"package":"<artifact-id>","run":"<run-id>"|null,"registered_at":"<rfc3339>"}`. `n` = max numeric stem + 1 (numeric, never bytewise: `10.json` sorts before `2.json`). A version is never rewritten: `register` fails with `concurrent register of model … version <n>, retry` if the key already exists. `register` only accepts an artifact of kind `package` already in the store.
- `registry/<model>/stages/<ulid>.json` = `{"v":1,"version":<n>,"stage":"<stage>"}`. The ULID is `max(Ulid::new(), last.increment())`, so it is monotonic even within one millisecond or with clock skew; the transition time is the ULID timestamp. The current state is the replay of the transitions in ULID order.
- Model names match `[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?` (lowercase only: no case-folding collisions on APFS) and the key must also pass `RelPath::parse`.

### D3 — Stages

`staging | production | archived`; a new version has no stage (`none`). Several versions may be `staging`; only one may be `production`: promoting another version to `production` archives the previous one in the replay. Rollback is `promote <name> <version> production`. Unknown model or version in `promote` is `Error::Config`; missing lookups are `Ok(None)`. `Model::resolve` takes a number (that version) or a stage (the version most recently moved to that stage and still in it). Malformed registry files (bad JSON, unknown `v`) are `StoreError::Backend`.

### D4 — Lineage link

`run` is recorded at `register` time: `--run` when given, else the run of `runs/latest.json` if the package is among its outputs, else `null`. Inputs (datasets, models, transforms) are the transitive closure of the package manifest `parents`, computed when showing a version and not stored (the manifest is the single source of truth; no sink is read). The registry is a garbage-collection root through the `package` field (`#130`).

### D5 — Single-writer limit

Registry writes assume one writer per model: the "key must not exist" check shrinks the `register` race to a tiny window but is not atomic, and concurrent `register` calls may overwrite each other. A real CAS arrives with `#120`.

## Consequences

- Stage history is free and auditable; no in-place mutation of any registry file.
- `show` costs O(versions + transitions) GETs; fine for the expected sizes.
- `#128` resolves `model:<name>@<stage|version>` through `Model::resolve` without duplicating the replay.
- The `memory` store cannot hold a registry across processes: the CLI rejects it.
