# 0025 — Triggers, actions and release steps as blocks

- Status: Accepted · 2026-12-31; amended for #291: own triggers and actions are `std/external`, not two more blocks (D10)
- Supersedes: [0015](0015-retrain-triggers.md) D1 (triggers are not blocks) and D6 (promotion only by hand); [0016](0016-drift-trigger-by-push.md) (`triggers.alerts`, body ignored, `--on-drift`)
- Refines: [0008](0008-edge-build-profiles-and-on-device-training.md) and [0019](0019-shared-serve-command-in-mallops-edge.md) (the edge build), [0011](0011-model-registry.md) (who registers), [0014](0014-http-control-api.md) (a second listener, `GET /v1/triggers`), [0015](0015-retrain-triggers.md) (D2, D3, D5: several triggers, where the cron parser lives), [0018](0018-mqtt-serving-transport.md) (`drift_topic`), [0020](0020-package-signing.md) (D4, who signs), [0024](0024-build-and-inference-pipelines.md) (D1, D3, D6, D8, D14, D15, D16, D18, `register`)

## Context

[ADR-0024](0024-build-and-inference-pipelines.md) puts the build and the inference of a model in blocks. Some steps of the lifecycle are still outside: when to retrain (`triggers:`), whom to tell about drift (`--on-drift`, `drift_topic`), and what to do with a new package (`register:`, `mallops sign`, `mallops models promote`). Each has its own syntax, and none can be replaced by own code.

The case to cover is a loop between two places: devices run the package and notice drift, a server collects their notifications, decides, trains again and releases the new version.

ADR-0015 refused triggers as blocks because a node that waits never lets `mallops run` end. That holds for a node of the DAG. Here triggers and actions are blocks in the file, but not nodes of the DAG.

`triggers:`, `--on-drift`, `drift_topic` and `mallops api` are not released yet, so they can change without a migration. `register:` is in 0.2 and joins the changes of ADR-0024 D19.

**D1 to D9 are the contract of v0.3. D10 fixes only the rules that v0.4 must respect**; its blocks are specified in their own issues.

## Example

```yaml
version: 1
name: churn
blocks:
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  features:
    use: std/preprocess.tabular
    with: { target: churned, steps: [{ split: { test: 0.25, seed: 42 } }, { scale: { method: standard } }] }
  model: { use: std/train.smartcore, with: { algorithm: logistic_regression } }
  eval:
    use: std/evaluate.classification
    with: { gate: { metric: f1, min: 0.65, baseline: churn, max_regression: 0.01 } }
  http: { use: std/source.http }
  reply: { use: std/sink.reply }
  watch: { use: std/monitor.profile }
  # new
  registered: { use: std/register, with: { model: churn } }
  nightly: { use: std/trigger.schedule, with: { cron: "@daily" } }
  drifted:
    use: std/trigger.alert
    with: { listen: "0.0.0.0:7701", path: /drift, token_secret: ALERT_TOKEN }
  retrain: { use: std/action.retrain, with: { cooldown: 6h } }
  notify:
    use: std/action.webhook
    with: { url: "${env:ALERT_URL}", token_secret: ALERT_TOKEN, device: "${env:DEVICE}" }
build:
  raw: {}
  features: { data: raw.dataset }
  watch: { data: raw.dataset }
  model: { train: features.train }
  eval: { model: model.model, test: features.test }
  registered: { package: inference.package }
  nightly: {}
  drifted: {}
  retrain: { on: [nightly.event, drifted.event] }   # either of them
inference:
  http: {}
  watch: { data: http.rows }
  features: { data: watch.rows }
  model: { data: features.rows }
  reply: { data: model.rows }
  notify: { on: watch.event }                       # the device tells the server
```

```bash
# on both: MALLOPS_SECRET_ALERT_TOKEN, the same value
# server
mallops api --triggers        # the API stays on 127.0.0.1:7700; a proxy adds TLS in front of port 7701
# device
ALERT_URL=https://server.example/drift DEVICE=press-07 mallops-edge serve --trust-package-io
```

## Decision

### D1 — A trigger says when, an action says what

- A **trigger** has no inputs and one output, `event`. An **action** has one input, `on`, and no outputs.
- `on` takes one reference or a list. **Any** event of the list starts the action.
- One event can start several actions. They are independent: one that fails does not stop the others.
- An action is the end of the chain. Steps that depend on each other are a pipeline, not actions.
- An event connects only to `on`, and `on` accepts only events. An event carries no data.
- The core recognises them by these ports (D3), not by their name. Their stage is `retrain`; `serve` stays for sources and sinks, so an action never counts as a sink. `std/register` has stage `version`.

### D2 — The section says who runs them

| Section | Run by | What gives events |
|---|---|---|
| `build` | `mallops api --triggers` | `std/trigger.*` |
| `inference` | the process that serves the package | `std/monitor.profile` |

- In `build`, `validate()` keeps triggers and actions apart from the DAG: `mallops run`, the cache and the lineage never see them. A change to a trigger changes no artifact.
- `mallops run` does not need their variables or secrets. The parser has no registry and cannot tell them from the other blocks, so an unset `${env:…}` of a `build` block stays literal, and `validate()` turns it into an error for the nodes of the DAG. Triggers and actions follow the rules that ADR-0024 has for inference-only nodes: a warning, no check on that field, `${env:MALLOPS_SECRET_*}` refused. Their variables are not recorded in `runs/<id>/config.json`.
- `mallops api --triggers` resolves them at start and at every change of the file. A variable or secret that is missing stops the start; after a change of the file it stops all the triggers until it is fixed, with one line in the log, as an invalid file does today.
- In `inference`, actions are part of the package, like the sinks. A different action is a different package; the address stays outside with `${env:…}`. In `package.json`, `in.on` is always a list. `std/predict.batch` does not start them, and `std/explain.package` ignores them.
- `event` is an output of `std/monitor.profile` only in `inference`, as `rows` is (ADR-0024 D3). Its `BlockSpec`, which describes `build`, does not change.
- The same trigger or action cannot be in both sections: define two blocks.

### D3 — The event

```json
{"v":1,"id":"01M8…","time":"2026-12-31T08:00:00.000Z","kind":"drift","status":"firing",
 "device":"press-07","package":"<id>","node":"watch","columns":["age"]}
```

| Field | Content |
|---|---|
| `kind` | `schedule`, `new_data`, `alert`, `drift`; more can be added |
| `status` | `firing` or `resolved` |
| `device`, `package`, `node`, `columns` | only if known |

- It never has values of the data.
- `node` is the node where the event was born. `std/trigger.alert` passes on the fields it received, and `with.device` of an action fills `device` only if it is absent.
- `std/monitor.profile` sends `firing`, with all the columns that are drifting, each time one more column starts; `resolved` only when none is left.
- In the block specs the port has `kind: blob`, `format: event`. As with `rows` in ADR-0024 D3, it only describes the port: no artifact has it.

### D4 — Triggers of v0.3

| Block | `with` | Fires |
|---|---|---|
| `std/trigger.schedule` | `cron` | as ADR-0015 D5 |
| `std/trigger.new_data` | none | as `triggers.new_data` today |
| `std/trigger.alert` | `kind`, one value (default: any); `listen`, `path`, `token_secret` | at each notification with `status: firing` |

The cron parser moves from `mallops-cli` to `mallops-std`.

**Where notifications arrive**

| `with` | Address | Token |
|---|---|---|
| without `listen` | `POST /v1/triggers/alert` of the API, for use on the same machine | that of the API |
| `listen: <address>:<port>` | `POST <path>` on a port of its own, where nothing else answers. `path` is `/v1/triggers/alert` if not given | `token_secret`, required |

- With `listen`, devices reach only this address: the rest of the API can stay on a loopback host.
- A notification reaches only the trigger of its address; those without `listen` share the one of the API. Several triggers can share a port with different `path`s, each with its own token, for example one for each site.
- There is no TLS, as for the API: a proxy goes in front of it. The token is required, so the `Host` header is not checked.
- A port that cannot be opened is treated as a missing variable (D2).
- Without `--triggers`, or without a trigger that uses it, the address of the API answers `404 triggers_off`. The answer is otherwise `202 {"signalled": true|false}`: true if a trigger fired.

**What a notification contains**

- With `"v": 1` the body is an event of D3: `kind` and `status` are required, other fields are dropped. Any other JSON object, such as that of an alert manager, is an event of kind `alert`, of which only `status: "resolved"` is read. What is not a JSON object is `400`.
- **The content is not trusted.** The server sets `id` and `time`. Text fields have at most 128 characters without control characters, `columns` at most 128 entries; an event outside these limits is `400`. A body above 64 KiB is `413`.
- There is no history: a notification that arrives while the server is off is lost, unless the sender tries again (D5).

### D5 — Actions of v0.3

| Block | In | `with` | Does |
|---|---|---|---|
| `std/action.retrain` | `build` | `cooldown` (default none) | starts a run of this pipeline |
| `std/action.webhook` | both | `url`, `token_secret`, `device`, the last two optional | one `POST` with the event |
| `std/action.mqtt` | both | `connection`, `topic`, `qos`, `device` (optional) | publishes the event |

**Retrain** runs **all** of `build`; unchanged nodes come from the cache.

- It goes through the run manager and the locks of ADR-0015 D3 and D4: one run at a time, and any number of events during a run start one run after it.
- `cooldown` (`<number>` and `s`, `m`, `h` or `d`) is the least time since the start of the last run of the pipeline, whoever started it. Events in between are not lost: they start one run when it ends. It is kept in memory: a restart of the server forgets it. Without it, a gate that keeps failing while devices keep notifying means a run after another on the same data.
- `runs/<id>/config.json` gains `trigger`: `[{"node":"drifted","event":{…}}]`, with only the last event of each trigger, `null` for a run started by hand. `GET /v1/runs/{id}` shows it; the lists of runs do not.

**Webhook.** The URL rules of today: no user, query or fragment, and with a token `https` or a loopback host. 5 s, no redirects.

- New: after a network error, `408`, `429` or `5xx` it tries again, with growing waits up to 5 minutes, until it succeeds, a newer event of the same `node` and `device` replaces it, or the process ends. Any other answer is logged and not repeated.
- Each `node` and `device` has its own wait, so one does not block another.
- At `SIGTERM` the waits are dropped and a call in progress has its 5 s.

**MQTT** is best-effort, as `drift_topic` today: a broker that is down is logged and tried again, and never stops the server or a trigger. `qos` is 0 or 1, default 1; `topic` has no placeholders. One connection for each action, opened with the process and opened again only if its `with` changes. As for `std/sink.mqtt`, `client_id` must differ from the others on the same broker, and `topic` must not be one that the source reads.

**In `inference`** an action starts after the reply and never delays it. At a `SIGHUP`, any change of `std/action.mqtt` is refused, as for a sink; a changed webhook is accepted only if it needs no new variable, secret or connection (ADR-0024 D16).

### D6 — `std/register`, a step of `build`

Input `package`, output `version`, `with.model`. It replaces `register:`.

- It is an ordinary node, never cached. No package, for example after a failed gate, means that it is skipped.
- It uses `mallops_core::models` through `ctx.store()`, which blocks already have. The rule that blocks never write artifacts or lineage does not change: the registry is metadata. The registry itself is still not a block (ADR-0006, ADR-0011).
- `version` is a `blob`, `json`: `{"model":"churn","version":4,"package":"<id>","created":true}`.
- A package that is already a version adds nothing: the output has its highest version, with `created: false`.
- A `memory` store is refused before the run, as today. A conflict with another writer fails the node.
- Unlike `register:`, it does not wait for the rest of the run: a version may stay registered although an unrelated branch fails.
- `mallops models register` stays for use by hand.

### D7 — `mallops-edge` runs everything `mallops serve` runs

ADR-0008 and ADR-0024 D16 keep own code out of the edge build. This was a choice, not a technical limit, and it breaks the promise that one package runs everywhere.

| Build | Runs |
|---|---|
| default, new `profile-edge-full` | every package that `mallops serve` runs: scripts, pickle models, gRPC, webhooks |
| `--no-default-features --features profile-edge` | as today, and `std/action.mqtt`: no own code, gRPC or HTTP client. For small devices. A package that needs more stops at start with the name of the node |

- Training stays out of both. CI checks that neither has `train-*`, `external` or `evaluate`, that the small one has no `predict-external`, and that the default one serves the same test packages as `mallops serve`.
- Own code needs `--trust-unsafe-flavors`, also for signed packages, as with `mallops serve`.
- The package has the scripts and the model, not Python: the interpreter and its libraries come from a container image or are installed on the device. Every long-lived process starts before the server is ready, so a missing library stops the start, not the first request.

**A container image is the recommended way to deliver own code.** `mallops-edge` runs the graph; the image only carries it, with Python and its libraries. v0.3 has an example `Dockerfile`, v0.4 a block (D10).

### D8 — Trust

- `std/action.webhook` and `std/action.mqtt` in a package: their variables, secrets, connections and TLS files are in its summary (ADR-0024 D6, D14). The `url` of a webhook counts as a connection, also when it is literal. So the package needs a signature or `--trust-package-io`.
- Triggers and actions of `build` are trusted like the rest of `mallops.yaml`, and run only with `--triggers`.
- Devices get the token of a `std/trigger.alert`, which opens **only** its address, never that of the API. An empty secret is an error at start.
- The direction is always from the device to the server: a device needs no open port, for notifications or for updates (D10).
- Whoever has that token can cause runs and can claim to be any device: `device` is declared, not proven, until v0.4 (D10). The gate, the single run at a time and `cooldown` limit the damage.

### D9 — Validation, API and what replaces what

| Path | Error |
|---|---|
| `triggers`, `register` | the section does not exist: use the blocks |
| `<section>.<id>.on` | missing on an action, empty, repeated, or not the `event` of a node of the same section |
| `<section>.<id>.<port>` | an event on a port that is not `on` |
| `inference.<id>` | `std/trigger.*` or `std/action.retrain` (for triggers, until v0.4) |
| `blocks.<id>` | trigger or action used in both sections |
| `blocks.<id>.cache`, `.seed` | no effect on a trigger or an action |
| `blocks.<id>.with…` | invalid cron, URL, duration or address; `listen` without `token_secret`; `path` or `token_secret` without `listen`; the same `listen` and `path` in two triggers |

**Warnings**: a trigger that nothing uses; an unset `${env:…}` of a trigger or an action.

| Before | Now |
|---|---|
| `triggers.schedule`, `.alerts`, `.new_data` | `std/trigger.schedule`, `.alert`, `.new_data`, with `std/action.retrain` |
| `serve --on-drift`, `--on-drift-token-secret` | `std/action.webhook` |
| `drift_topic` | `std/action.mqtt` |
| `register:` | `std/register` |
| `GET /v1/triggers` | `{"scheduler":true,"triggers":[…],"actions":[…]}`, each entry with `id`, `use`, `last_fire` (since the start of the server) and `next_fire` (only `std/trigger.schedule`, else `null`) |

`mallops graph` draws triggers and actions with the other nodes and their connections with dashed lines; in JSON these have `"kind":"event"`, and the others do not change. In `PipelineBuilder`, `on` takes a list of references.

### D10 — Rules for v0.4

v0.4 adds blocks and optional fields. **Files written for v0.3 stay valid.**

| Block | What it is for | Rules to respect |
|---|---|---|
| `std/trigger.alert` with `devices`, `within` | "5 devices in 24 hours" | counts **different** devices that are still firing. **Each device can have its own token, and its name comes from the token**, not from the notification: a device cannot pass for another, and one can be shut out alone. Only notifications about the package in production count, if the model has one. The history, and what each trigger has already used, are kept in the store for each pipeline and survive a restart |
| `std/external` as a trigger or an action | own rules and own actions | the program starts, reads a JSON file and ends. Processes, environment and `files` follow ADR-0024 D9 and D14: nothing inherited, code and secrets each with their permission. A trigger gets the history and the outcome of the last runs of this pipeline. How the file says it is decided in [#321](https://github.com/bighands2304/mallops/issues/321) |
| `std/trigger.run` | "the new model is worse, try again" | fires at the end of a run by outcome. A maximum number of attempts is required and survives a restart. On unchanged data a retrain gives the same model |
| `std/trigger.schedule`, or an own trigger, in `inference`; `std/source.file`, `std/sink.file` | inference at a given time | the event starts a **source**, which gains the input `on` and reads the rows; there is still one source. Paths stay inside a folder chosen on the device. Lag and window steps must not be cut between two requests |
| `std/sign`, `std/promote` | release without a person | steps of `build`: `std/sign` takes `package`, `std/promote` takes `version`. **Only a version with `created: true` is promoted**: otherwise, after a rollback by hand, a nightly run on unchanged data would put the bad version back in production |
| `std/image` ([#119](https://github.com/bighands2304/mallops/issues/119)) | a container image of the package | one image for the whole graph, never one container for each block. The package is the last layer, so after a retrain only that is downloaded. Base image by digest. No secrets and no permissions inside |
| `std/rollout` | the devices take the new version | needs its own ADR. **The device asks for the new version; the server never contacts a device.** Its credentials can only read, and it activates only a version signed with a key that never leaves the server, images included: a device that is broken into cannot give a model to the others. After `std/image`: for images it relies on a container registry |

Also in v0.4: notifications kept on the disk of the device while it is offline, notifications received over MQTT, and events of kind `quality` from a monitor that receives the true values ([#250](https://github.com/bighands2304/mallops/issues/250)). NATS follows in v0.5 ([#82](https://github.com/bighands2304/mallops/issues/82), [#83](https://github.com/bighands2304/mallops/issues/83)).

## Considered options

| Point | Refused | Why |
|---|---|---|
| Place | a section `automation:` | one more section for what is, today, only the retrain |
| | keeping `triggers:` | own code cannot be a trigger, and a trigger can only retrain |
| | a trigger as an input of the train block | the arrow points to the middle, but everything runs again; every train block would need the port |
| | triggers as nodes of the DAG | a run would never end (ADR-0015) |
| Shape | trigger and action in one block | every condition would be written again for every action |
| | `std/trigger.external` and `std/action.external` | more blocks for the same thing, own code (ADR-0024 D8) |
| | `all: […]` next to `on` | "at the same time" needs a time window; a script says it better |
| | actions with outputs | a second engine for pipelines |
| | rows inside the event | a second way to move data; a source already reads them |
| Alerts | aggregation on the devices | a device does not know the others |
| | the token of the whole API for devices | who can notify could read and change everything |
| | only a second token on the port of the API | the whole API would be reachable from the network of the devices |
| Updates | the server sends the new version to the devices | each device would need an open port and credentials on the server, and one that is off would miss it |
| Retry | trying again with another seed | sooner or later one passes the gate by chance |
| Release | register, sign and promote as actions | they need the package, and an event carries no data |
| | a special handle for the registry in `Context` | `ctx.store()` already gives access, and `std/evaluate` already reads the registry with it |
| Edge | one build without own code | a package would run on the server and not on the device |
| | one build with everything | too large for small devices |
| | only container images | no Docker on small devices, and no swap without a restart |
| | one container for each block | network and one more service for each block |

## Consequences

- One file describes the loop: how the model is made, how it is used, when it is made again.
- There is a third kind of connection, next to artifacts and rows.
- In v0.3 each notification asks for a run: with many devices use `cooldown`, or only the schedule, until v0.4 can count them.
- In v0.3 a new version reaches a device by copying the store, and promotion is by hand.
- A small device without an HTTP client notifies over MQTT; until v0.4 something must forward the message to the server.
- New data must reach the source of the pipeline by other means.
- The default `mallops-edge` becomes larger.
- Pipeline files that use `register:` must change.

**To update with the implementation**: SPEC §3.8 to §3.13 and §5, ARCHITECTURE §7, the guide `pipeline-yaml`, the references `serve`, `edge`, `api`, `cli`, `models` and `profile`, new pages for triggers and actions, and the check of the edge features in CI.
