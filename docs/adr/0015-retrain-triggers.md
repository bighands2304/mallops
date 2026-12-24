# 0015 — Retrain triggers

- Status: Accepted · 2026-12-24
- Refines: [0007](0007-core-contracts-revision.md), [0011](0011-model-registry.md), [0014](0014-http-control-api.md)

## Context

A pipeline runs only when someone types `mallops run` or calls `POST /v1/runs`. FR-RET-1/2 ask for retraining on a schedule, on a drift alert, on new data or on request, and [SPEC](../SPEC.md) planned these triggers "as blocks". The goal is that launching a pipeline, and so retraining, can be fully automated with nobody at a terminal: `triggers:` is the single place for it, and new trigger kinds are added there as keys.

Constraints:

- The DAG is batch and finite ([ADR-0007](0007-core-contracts-revision.md) D5). A trigger waits indefinitely: as a node it would keep the run open and has no cache key.
- Two runs of the same pipeline must never overlap. They duplicate work and side effects (deploys), and the one that finishes last overwrites `runs/latest.json` even if it started first. The registry is no longer the reason: since [ADR-0013](0013-store-delete-list-and-cas.md) a concurrent `register` fails with a conflict instead of overwriting (the limit of [ADR-0011](0011-model-registry.md) D5).
- `mallops api` already starts, follows and cancels runs as child processes, one at a time ([ADR-0014](0014-http-control-api.md) D4), but only that API process knows about them: a `mallops run` in a terminal is invisible to it.
- `mallops.yaml` is trusted code (ADR-0007 D7), so starting a run is code execution and needs the operator's consent.

## Decision

### D1 — Triggers are not blocks

Like `serve`, a trigger is not a DAG node. Triggers live in an optional top-level section of `mallops.yaml`:

```yaml
triggers:
  schedule: ["0 3 * * *"]   # cron expressions, UTC
```

- The core gets an additive `PipelineConfig.triggers` with `deny_unknown_fields`, so other trigger kinds can be added later. The core only carries the strings.
- `${env:…}` is not interpolated there, as in `serve:` and `register:`.
- The CLI parses the expressions in `check_backends`, so `mallops validate`, `mallops run`, `PUT /v1/pipeline` and `POST /v1/pipeline/validate` all reject an invalid one.
- `mallops run` ignores the section otherwise: it always runs once, now.

### D2 — The scheduler lives in `mallops api --triggers`

- `--triggers` is off by default and separate from `--allow-write`. Without it nothing starts by itself, and a file with `triggers:` logs a warning at startup. Enabling the schedule does not open the write endpoints, and `--allow-write` does not enable the schedule.
- Scheduled runs and `POST /v1/runs` go through the same run manager, so ADR-0014 D4 holds for both: one active run per process, visible at `GET /v1/runs/{id}/events` and stopped by `POST /v1/runs/{id}/cancel` (which still needs `--allow-write`).
- The manual trigger is the existing `POST /v1/runs`, or `mallops run`.

### D3 — Overlapping fires are coalesced, without a pending state

One sequential task per API process:

1. Wait for the next fire.
2. If a run is active, wait for its `finished` event; repeat if a manual run got in first.
3. Start one run.
4. Compute the next fire from the current time, and go back to 1.

Any number of fires during a run therefore produce exactly one run after it. Rules:

- The task sleeps at most 60 s, then re-reads the file and the wall clock. Edits to `triggers:` apply without a restart, and a suspended machine or a clock change delays a fire by at most that long once the machine is awake.
- While the file is invalid nothing fires; the problem is logged once.
- A run that cannot be spawned is logged and the task waits for the next fire. When the API shuts down the task ends.
- Each scheduled run logs `trigger: run <id> started` and its outcome: with `lineage: off` there is no other trace of it.
- A manual request is not queued: during an active run it gets `409 run_active`, as today.

### D4 — One lock per pipeline across processes

- `mallops run` takes an exclusive lock on `<store.path>/run-<hash>.lock`, where `<hash>` is the hash of the pipeline `name` (which may contain characters a file name cannot). It takes it after opening the store and holds it until after `register:`. Different pipelines sharing a store do not block each other.
- The lock is `std::fs::File::try_lock` (stable within the MSRV, no dependency). The OS releases it when the process ends, so a crash leaves no stale lock.
- If it is taken, `mallops run` fails at once: another run of this pipeline is active. If the file system does not support locks it logs a warning and runs without one, because such runs work today.
- Scheduled runs are started with the hidden flag `--wait-lock`: they retry every second, and a cancel ends the wait. The fire is not lost when someone is running the pipeline in a terminal, and later fires coalesce behind it (D3).
- The scheduler holds a second lock of its own, on a different file than the runs it starts, for as long as it lives. A second `mallops api --triggers` on the same pipeline and store fails at startup, otherwise every fire would run twice.
- Only `local` stores are locked. `memory` and `object` stores have no lock.

### D5 — Cron syntax

Parsed by a small module of the CLI (`cron.rs`):

- Five fields (minute, hour, day of month, month, day of week `0`–`7`, where `0` and `7` are Sunday), each `*`, a number, a range, a list, or a step (`*/15`, `1-30/5`); plus `@hourly`, `@daily` and `@weekly`. Times are UTC.
- When both day of month and day of week are restricted (not `*`), a day matches if **either** does, as in classic cron.
- Rejected: a zero step (`*/0`), inverted ranges (`5-1`), names (`MON`, `JAN`), and expressions that never occur (`0 0 30 2 *`). The search for the next occurrence is limited to 9 years, enough for 29 February across a skipped leap year (2096 to 2104).

### D6 — Promotion stays manual; drift and new data are follow-ups in v0.3

- A triggered run is an ordinary run. The `std/evaluate` gate decides whether a package is produced, and `register:` then creates a version **without a stage** (ADR-0011). Moving it to `staging` or `production` is still `mallops models promote`. Automatic promotion is opt-in and not part of this ADR.
- **New data**: a schedule plus the cache already covers local ingests, since a run whose inputs did not change is served from the cache. An event-driven trigger, `triggers.new_data`, is [#252](https://github.com/bighands2304/mallops/issues/252) (v0.3).
- **Drift alert**: `triggers.drift` is [#251](https://github.com/bighands2304/mallops/issues/251) (v0.3): the scheduler polls the `/monitor` endpoint of `mallops serve`, plus an adapter for external alerts. Both go through the same coalescing and lock as `schedule`. An alert manager cannot call `POST /v1/runs` directly: it sends its own JSON, which the strict request body rejects, and an alert during a run would get `409` and be lost instead of coalesced. It needs an adapter or a dedicated endpoint.

## Considered options

- **Triggers as blocks**: a node that waits keeps `mallops run` from ending and has nothing to cache. A block that skips the run when nothing changed still needs something to start the run. Rejected.
- **A separate `mallops watch` process**: no HTTP port or token, but its runs would be invisible to the API and only the file lock would prevent overlaps with it, which `object` stores do not have. Deferred: it can reuse `cron.rs` and the lock if a need appears.
- **Reusing `--allow-write`**: whoever wants only a schedule would also open the endpoints that edit the pipeline and start runs. Rejected.
- **A "pending" flag in the run manager**: more state to keep consistent; the sequential task coalesces without it. Rejected.
- **One lock per store**: simpler, but it breaks different pipelines running in parallel on a shared store. Rejected.
- **A cron crate**: a new dependency for five numeric fields. Rejected.
- **The system's cron calling `mallops run`**: keeps working, and D4 makes it safe on `local` stores, but there is no coalescing and nothing to follow or cancel through the API.

## Consequences

- A pipeline retrains unattended with one flag and one line of YAML, with no new dependency or process type.
- Fires that fall while no `mallops api --triggers` is running are lost; they are not recovered at startup.
- A second `mallops run` of the same pipeline on a `local` store now fails instead of running in parallel.
- When a terminal run holds the lock, `POST /v1/runs` still answers `202` and the run then ends as `failed`: the API sees only its own runs.
- On `object` stores nothing prevents two processes or machines from running the same pipeline together: run a single scheduler.
- The scheduler's lock is taken at startup: after changing `name` or `store` in the file, restart the API.
- `mallops gc --delete` does not take the lock and is still unsafe during a run. With unattended runs this is easier to hit: do not use it while triggers are active.
- Not every scheduled run is cheap. Remote ingests download again, and `std/external` without `watch_files` and `std/deploy.*` are never cached, so they execute at every fire.
- [SPEC](../SPEC.md) (principle 2, FR-RET-1/2, FR-API-8, §5) and [ARCHITECTURE](../ARCHITECTURE.md) no longer describe triggers as blocks.
