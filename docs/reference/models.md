---
since: 0.2.0
---

# `mallops models`

Model registry on top of the [artifact store](store.md): a model **name** has numbered, immutable
**versions** (each pointing to a `package` artifact) and a lifecycle **stage** per version.
See [SPEC FR-VER-1, FR-VER-2, FR-DEP-3](../SPEC.md#38-model-versioning),
[ARCHITECTURE §6.1](../ARCHITECTURE.md#61-artifact-store) and [ADR-0011](../adr/0011-model-registry.md).

The registry never runs blocks. It needs a persistent store (`local`, or an object store); with
`store.kind: memory` (or an object store on `memory://`) every subcommand fails with
`the model registry needs a persistent store`, because the registry would not outlive the process.
Like the other store commands it reads the store from `--file` (default `mallops.yaml`) and does not
create a missing local store.

## Commands

```bash
mallops models [-f <FILE>] register <NAME> [--package <ID>] [--run <RUN>]
mallops models [-f <FILE>] list
mallops models [-f <FILE>] show <NAME>
mallops models [-f <FILE>] promote <NAME> <VERSION> <STAGE>
```

| Command | Behavior |
|---|---|
| `register <NAME>` | Adds the next version (`max + 1`, starting at `1`) pointing to a package. `--package` defaults to the `serve.package` output of the latest run (`runs/latest.json`, the same resolution as [`mallops serve`](serve.md)). The id must be a `package` artifact already in the store. A new version has no stage. Prints `<NAME>: registered version <N> (package <ID>)`. |
| `list` | One model name per line, sorted; only models with at least one version. |
| `show <NAME>` | Versions (ascending), the current stage of each, the lineage of each version, and the stage history (see below). |
| `promote <NAME> <VERSION> <STAGE>` | Moves a version to `staging`, `production` or `archived`. Prints `<NAME>: version <VERSION> -> <STAGE>`. |

All subcommands exit `0` on success and `1` on error.

### Names

`<NAME>` must match `[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?`: lowercase only, at most 64 characters,
first and last character alphanumeric. `../x`, `A`, `a/b`, `a@b`, `a.` and reserved device names such
as `con` are rejected (`invalid model name …`).

## Stages

The library type is `mallops_core::models::ModelStage` (not to be confused with the block `Stage`).

| Stage | Meaning |
|---|---|
| none | Just registered (shown as `none`). |
| `staging` | Candidate. Several versions may be in `staging` at once. |
| `production` | The live version. Only one per model: promoting another version to `production` moves the previous one to `archived`. |
| `archived` | Retired. Can also be set by hand. |

Promoting the current `production` version to another stage leaves the model with no `production`
version. The current state is derived by replaying the transitions in order, so the whole history is
kept.

### Rollback

Rollback is a promotion of an older version, in one command:

```bash
mallops models promote churn 2 production   # v2 live, previous production archived
mallops models promote churn 1 production   # rollback: v1 live again, v2 archived
```

## Automatic registration (`register:` in `mallops.yaml`)

Instead of running `mallops models register` by hand after every run, add a top-level `register:`
section alongside `serve:` in [`mallops.yaml`](../guides/pipeline-yaml.md#register):

```yaml
serve:
  package: package.package
register:
  model: churn
```

- Requires `serve:` (validated by `mallops validate`, along with `register.model`) and a persistent
  store (checked by `mallops run` before running the DAG).
- After a completely successful `mallops run` (same condition as `runs/latest.json`: every node
  `Succeeded`, `0` skipped), registers the `serve.package` artifact under `register.model` with the
  run ID.
- **Idempotent:** if any existing version of `register.model` already holds that exact package ID,
  no new version is created (`<model>: package already version <N>, not registered`).
- **No auto-promote:** new versions start with stage `none`; promote explicitly with
  `mallops models promote`.

## Serving and evaluating from the registry

- **Serving (`mallops serve`):** pass `model:<name>@<version|stage>` (e.g.
  `mallops serve model:churn@production` or `model:churn@2`) to resolve the package from the
  registry. On Unix, `kill -HUP <pid>` re-resolves the selector, so `mallops models promote` +
  `SIGHUP` performs a zero-downtime rollout or rollback. See [`mallops serve`](serve.md).
- **Regression gate (`std/evaluate.*`):** set `gate.baseline: <model>` (and optional
  `max_regression`) to compare candidate metrics against the current `production` version of a
  registered model. See [`std/evaluate`](evaluate.md#quality-gate-semantics).

## `show` output

```text
model: churn
production: 2 (package 9c04e1a7…)
version 1: stage archived, run 01M9QDA6H7A2MW78K7D17GR03W, registered 2026-12-13T09:56:29.475Z
  package 3ed95526…
  input 67dd2110… (model)
  input b6f4b86f… (transform)
  input 279af455… (features)
  input 3a19f17f… (dataset)
version 2: stage production, run 01M9QDC2K8V0Q3JXT1F6Y4ZB7N, registered 2026-12-13T09:58:02.113Z
  package 9c04e1a7…
  …
history:
  2026-12-13T09:56:29.496Z version 1 -> production
  2026-12-13T09:58:10.427Z version 2 -> production
```

(ids shortened here; `show` prints them in full). The second line is stable for scripts:
`production: <N> (package <ID>)`, or `production: none` when no version is in production. Each version
lists its stage (`none` if never promoted), `run` (`-` when unknown), registration time, `package` id
and **inputs**; `history` lists the transitions, oldest first, with the time taken from the ULID (the implicit archiving of the previous production is not listed).

- **run**: `--run` when given (validated as a run id); otherwise the run of `runs/latest.json` if the
  package is among its outputs; otherwise `-`. After a cache hit this is the most recent run that
  reused the package, not necessarily the run that first produced it.
- **inputs**: the transitive closure of the `parents` of the package manifest (models, transforms,
  features, datasets), breadth-first, with artifact id and kind. They are read from the manifests at
  `show` time and are not stored in the registry; no lineage sink is read. A parent missing from the
  store is skipped.

## Errors

All errors exit `1` with a message on stderr; the registry-specific ones are:

| Message (after `error: `) | Cause |
|---|---|
| `` config error: invalid model name `<NAME>` (…) `` | Name does not match the rule above. |
| `` config error: concurrent register of model `<NAME>` version <N>, retry `` | The version key was taken by a concurrent `register` between listing and writing; re-run (see Limits). |
| `` artifact store error: store backend error: malformed registry entry `<KEY>`: … `` | A registry file is not valid JSON, misses a field, has an unknown `v` or run id, or a transition names an unknown version. |

## Storage format

Stage files are written through the store's `put_meta` and version files through the create-only `put_meta_if_absent` (on `LocalStore` under `meta/`):

| Key | Content |
|---|---|
| `registry/<model>/<n>.json` | `{"v":1,"package":"<artifact-id>","run":"<run-id>"\|null,"registered_at":"<rfc3339>"}`. Written once, never modified. |
| `registry/<model>/stages/<ulid>.json` | `{"v":1,"version":<n>,"stage":"staging"\|"production"\|"archived"}`. One file per transition; the ULID orders them (monotonic per writer) and carries the time. |

The registry holds a reference to each `package` id; those packages are roots for garbage collection
([`#130`](https://github.com/bighands2304/mallops/issues/130)).

## Limits

- **Concurrent `register`.** `register` writes the version key with the store's create-only
  `put_meta_if_absent` ([ADR-0013](../adr/0013-store-delete-list-and-cas.md)),
  so two concurrent calls on the same model never overwrite each other: one gets the version, the
  other fails with `concurrent register, retry` and can be re-run. This is atomic on `LocalStore`,
  `MemoryStore` and `ObjectArtifactStore`; a custom store that keeps the default
  `put_meta_if_absent` is correct only with a single writer. Stage promotions are append-only and
  safe to run concurrently, though concurrent promotions to `production` resolve by ULID order.
- Stage changes do not redeploy automatically: a running [`mallops serve`](serve.md) started with
  `model:<name>@<stage>` switches to the newly promoted version only after receiving `SIGHUP` on
  Unix (or after a restart).

## Library API

`mallops_core::models` exposes `register`, `promote`, `load` and `list` as functions over
`&dyn ArtifactStore`. `load` returns a `Model` (versions ascending with their current `ModelStage`, history
oldest first) with `Model::production()` and `Model::resolve(selector)`: a number selects that
version; a stage name selects the version most recently moved to that stage (implicit archiving included)
that is still there; anything else is `Error::Config`. Missing lookups (`load`, `resolve`) return
`Ok(None)`; invalid input, a missing or non-`package` artifact in `register`, and an unknown version in
`promote`
are `Error::Config`; malformed registry files are `StoreError::Backend`.
