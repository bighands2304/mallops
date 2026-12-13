---
since: 0.2.0
---

# `mallops models`

Model registry on top of the [artifact store](store.md): a model **name** has numbered, immutable
**versions** (each pointing to a `package` artifact) and a lifecycle **stage** per version.
See [SPEC FR-VER-1, FR-VER-2, FR-DEP-3](../SPEC.md#38-model-versioning),
[ARCHITECTURE §6.1](../ARCHITECTURE.md#61-artifact-store) and [ADR-0011](../adr/0011-model-registry.md).

The registry never runs blocks. It needs a persistent store (`local`, or an object store); with
`store.kind: memory` every subcommand fails because the registry would not outlive the process.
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
| `register <NAME>` | Adds the next version (`max + 1`, starting at `1`) pointing to a package. `--package` defaults to the `serve.package` output of the latest run (`runs/latest.json`, the same resolution as [`mallops serve`](serve.md)). A new version has no stage. Prints the new version number. |
| `list` | One registered model name per line. |
| `show <NAME>` | Versions (ascending), the current stage of each, the stage history, and the lineage of each version. |
| `promote <NAME> <VERSION> <STAGE>` | Moves a version to `staging`, `production` or `archived`. Unknown model or version is an error (exit `1`). |

### Names

`<NAME>` must match `[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?`: lowercase only, at most 64 characters,
first and last character alphanumeric. `../x`, `A`, `a/b`, `a@b`, `a.` and reserved device names such
as `con` are rejected (`invalid model name …`).

## Stages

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

## `show` output

`show` prints a stable first line with the production version, then every version:

```text
production: 2 (package 7ed1b5d7…)
```

or `production: none` when there is none. Each version lists its stage, `run` (`-` when unknown),
`package` id, the **inputs** and the stage history.

- **run**: at `register` time, the run of `runs/latest.json` if the package is among its outputs;
  otherwise the value of `--run` (validated as a run id); otherwise `-`. After a cache hit this is the
  most recent run that reused the package, not necessarily the run that first produced it.
- **inputs**: the transitive closure of the `parents` of the package manifest (datasets, transforms,
  models), with artifact id and kind. They are read from the manifests at `show` time and are not
  stored in the registry; no lineage sink is read.

## Storage format

Both kinds of files are written through the store's `put_meta` (on `LocalStore` under `meta/`):

| Key | Content |
|---|---|
| `registry/<model>/<n>.json` | `{"v":1,"package":"<artifact-id>","run":"<run-id>"\|null,"registered_at":"<rfc3339>"}`. Written once, never modified. |
| `registry/<model>/stages/<ulid>.json` | `{"v":1,"version":<n>,"stage":"staging"\|"production"\|"archived"}`. One file per transition; the ULID orders them (monotonic per writer) and carries the time. |

The registry holds a reference to each `package` id; those packages are roots for garbage collection
([`#130`](https://github.com/bighands2304/mallops/issues/130)).

## Limits

- **One writer per model.** `register` refuses to overwrite an existing version
  (`concurrent register, retry`), but the check is not atomic: two concurrent `register` calls on the
  same model can still overwrite each other. A compare-and-swap in the store arrives with
  [`#120`](https://github.com/bighands2304/mallops/issues/120). Stage promotions are append-only and
  safe to run concurrently, though concurrent promotions to `production` resolve by ULID order.
- Stage changes do not redeploy anything: a running [`mallops serve`](serve.md) is not affected.

## Library API

`mallops_core::models` exposes `register`, `promote`, `load` and `list` as functions over
`&dyn ArtifactStore`, plus `Model::resolve(selector)` (a number is a version, anything else a stage).
Missing lookups return `Ok(None)`; invalid input is `Error::Config`.
