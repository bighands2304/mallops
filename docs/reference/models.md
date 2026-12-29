---
since: 0.2.0
---

# `mallops models`

The model registry gives packages a **name**, numbered **versions** and a **stage** (`staging`, `production`, `archived`).
It lives in the [artifact store](store.md) (not `memory`) and never runs blocks.

```bash
mallops models register churn                 # new version from the last successful run
mallops models list
mallops models show churn
mallops models promote churn 2 production     # v2 live, the previous production is archived
mallops models promote churn 1 production     # rollback
```

| Command | What it does |
|---|---|
| `register <name> [--package ID] [--run RUN]` | adds the next version; by default the package of the last [successful run](cli.md#mallops-run): `inference.package` <!-- md:since 0.3.0 -->, or `serve.package` without that section. New versions have no stage |
| `list [--json]` <!-- md:since 0.3.0 --> | model names; `--json` prints `{"models": [...]}` |
| `show <name> [--json]` <!-- md:since 0.3.0 --> | versions, stages, history, and what each version was built from; `--json` prints the same data |
| `promote <name> <version> <stage>` | moves a version to `staging`, `production` or `archived` |

**Names:** lowercase letters, digits, `.`, `_`, `-`, up to 64 characters, starting and ending with a letter or digit.

**Stages:** many versions can be in `staging`; only one is in `production`: promoting another moves the current one to
`archived`. Every change is kept in the history.

## Using the registry

- **Register after every run:** add [`register: { model: churn }`](../guides/pipeline-yaml.md#register) to
  `mallops.yaml`. A package already registered is not added twice.
- **Serve:** `mallops serve model:churn@production` (or `@2`). After a `promote`, `kill -HUP <pid>` switches the running
  server without downtime ([details](serve.md#updating-the-model-without-downtime)).
- **Gate:** `gate: { metric: f1, baseline: churn }` in [`std/evaluate`](evaluate.md#compare-with-production) blocks a model
  worse than the one in production.
- **Keep:** every registered package is kept by [`mallops gc`](cli.md#mallops-gc).
- **Sign:** `mallops sign model:churn@production --key-secret NAME` signs the registered package
  ([Signing](package.md#signing)) <!-- md:since 0.3.0 -->.

## `show`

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

The second line is stable for scripts: `production: <N> (package <ID>)` or `production: none`.
`input` lines list the artifacts the package was built from (model, preprocessing, features, data).

With `--json`, `show` prints `{"name", "production": {"number", "package"} | null, "versions": [{"number", "stage", "run",
"registered_at", "package", "inputs": [{"id", "kind"}]}], "history": [{"at", "version", "stage"}]}`; `stage` and `run` are
`null` when unset (text shows `none` and `-`).

## Notes

- Two `register` at the same time never overwrite each other: one fails with `concurrent register … retry`.
- A promotion does not touch running servers until they receive `SIGHUP` or restart.
- From Rust: `mallops_core::models::{register, promote, load, list}`.

## Storage format

In the store's metadata: `registry/<model>/<n>.json`, one file per version, never modified, and
`registry/<model>/stages/<id>.json`, one file per stage change.
