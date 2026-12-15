---
since: 0.2.0
---

# `std/deploy.local` and `std/deploy.docker`

<!-- md:feature deploy-local -->
<!-- md:feature deploy-docker -->
<!-- md:experimental -->

Deploy blocks start [`mallops serve`](serve.md) on a `package` artifact as the last node of a pipeline,
so `mallops run` ends with a live endpoint. They are ordinary DAG nodes (`Stage::Deploy`); the server
itself stays outside the DAG ([ADR-0007 D5](../adr/0007-core-contracts-revision.md)): the block waits
only until the server answers `GET /ready`, never for its whole life.
See [SPEC FR-DEP-1](../SPEC.md#39-deploy) and [ARCHITECTURE §7.1](../ARCHITECTURE.md#71-deploy-blocks).

| Block | Cargo feature | Starts |
|---|---|---|
| `std/deploy.local` | `deploy-local` | a detached `mallops serve` process on this machine (Unix only) |
| `std/deploy.docker` | `deploy-docker` | a container running `mallops serve` (needs `docker`) |

Both features are not in `default` and are enabled in `mallops-cli`. The blocks are registered with
`register_deploy` (they need the path of the `mallops` binary), not by `register_std`.

```yaml
blocks:
  deploy:
    use: std/deploy.local
    in: { package: package.package }
    with:
      name: churn
      port: 8080
```

## Ports

| Port | Direction | Kind | Notes |
|---|---|---|---|
| `package` | in | `package` | the model to serve |
| `deployment` | out | `blob` (format `json`) | the deployment record, see below |

The block is never cached (`CachePolicy::Uncacheable`): it runs on every `mallops run`.

## Configuration (`with:`)

| Key | Blocks | Default | Meaning |
|---|---|---|---|
| `name` | both | required | Deployment name, `[a-z0-9_-]`, 1–63 characters. Identifies the deployment for redeploy and `mallops deploy stop`. |
| `host` | both | `127.0.0.1` | Bind address (docker: host side of the published port; the server inside binds `0.0.0.0:8080`). Must not be empty. |
| `port` | both | `8080` | Port; `0` is rejected (the endpoint must be known). |
| `trust_unsafe_flavors` | both | `false` | Same as `mallops serve --trust-unsafe-flavors`. |
| `auth_token_secret` | both | none | Name (`[A-Za-z0-9_]+`) of the secret holding the bearer token, as in `serve` (read from `MALLOPS_SECRET_<NAME>`); checked before anything is started. Only the name, never the value, is written to the record. `${secret:…}` inline in `with:` is rejected. |
| `ready_timeout_secs` | both | `60` | How long to wait for `GET /ready` (at least `1`). |
| `image` | docker | required | Image that has `mallops` (≥ 0.2.0) in its `PATH` (a non-empty string), unless `mallops_bin` is set. |
| `mallops_bin` | docker | none | Host path of a `mallops` binary, mounted read-only at `/usr/local/bin/mallops`. |

There are no free-form server arguments: unknown keys are rejected.

## Output `deployment`

A JSON record, also written to `.mallops-deploy/<name>.json` next to the pipeline file:

```json
{
  "target": "local",
  "name": "churn",
  "package": "<64-hex-artifact-id>",
  "endpoint": "http://127.0.0.1:8080",
  "pid": 12345
}
```

`pid` is set for `local`; for `docker` the record has `container` (name) and `image` instead of `pid`:

```json
{
  "target": "docker",
  "name": "churn",
  "package": "<64-hex-artifact-id>",
  "endpoint": "http://127.0.0.1:8080",
  "container": "mallops-churn-1a2b3c4d",
  "image": "ubuntu:24.04"
}
```

## Behavior

### `std/deploy.local`

1. Runs `mallops -f <pipeline> serve <package> --transport http --host H --port P …` in its own process group, with
   stdin closed and stdout/stderr appended to `.mallops-deploy/<name>.log`. The process outlives
   `mallops run`. Of the environment only `MALLOPS_SECRET_<auth_token_secret>` is passed on among the
   `MALLOPS_SECRET_*` variables; the others are removed.
2. Polls `GET /ready` until it returns `200`, the child exits, or `ready_timeout_secs` elapses. On
   failure the process group is killed, no record is written and the error carries the last ~20
   lines of the log.
3. Checks via `/health` that the answering server is the child it started (its `pid`), so a foreign
   server already on the port is never mistaken for the deployment.

### `std/deploy.docker`

1. Writes a store-only pipeline to `.mallops-deploy/<name>.pipeline.yaml` and runs
   `docker run -d --name mallops-<name>-<hash8> --label mallops.deploy=<hash> -p <host>:<port>:8080 …`.
   `<hash>` is the BLAKE3 of the absolute state directory (`<hash8>` its first 8 hex digits), so
   deployments of different pipelines never share a container name.
2. Mounts, all read-only (`--mount type=bind,…,readonly`): the local artifact store at `/store`, the
   generated pipeline at `/deploy/mallops.yaml`, and, with `mallops_bin`, that host binary at
   `/usr/local/bin/mallops`. Paths containing `,` are rejected.
3. Runs `mallops -f /deploy/mallops.yaml serve <package> --transport http --host 0.0.0.0 --port 8080` in the container
   (so the image must have `mallops` ≥ 0.2.0 in its `PATH`, or you give `mallops_bin`; a binary built on the
   host must match the image's libc).
4. With `auth_token_secret`, passes `-e MALLOPS_SECRET_<NAME>` **without a value**: docker reads it
   from the environment of `mallops run`, so the token never appears in the command line, the
   record or the generated pipeline.
5. Polls `GET /ready` until `200`, the container stops running, or `ready_timeout_secs` elapses; on
   failure it removes the container, writes no record and reports the last 20 lines of
   `docker logs`.

**Ownership.** Before every `docker rm -f` the block runs `docker inspect` and compares the
`mallops.deploy` label with that of its own state directory. A container with the same name but a
different (or no) label is never removed: the block fails instead. A leftover container from an
earlier failed start (no record) is cleaned up the same way.

## Redeploy and idempotency

- Same `name`, record present, and the server still answers with the same package → nothing is
  restarted; the existing record is returned. For `local` the `/health` `pid` must also match the
  record; for `docker` the owned container must be running and the `endpoint` and `image` unchanged
  (changing `image`, `host` or `port` redeploys). A change of `auth_token_secret` or
  `trust_unsafe_flavors` also redeploys: both are kept in the record (the secret by name only).
- Otherwise the old deployment is stopped, whatever its target (`local` or `docker`), and its record
  removed; then a new one is started, so promoting a new package and re-running the pipeline
  replaces the server. If the new start fails, no record is left.
- Two nodes with the same `name` act on the same record; give each deployment a unique name.

## Stopping: `mallops deploy stop <name>`

```bash
mallops deploy stop churn
```

See [`mallops deploy`](cli.md#mallops-deploy). For `local`, the process group receives `SIGTERM` only
if `/health` reports the recorded `pid` (and the same package, or `null` while loading), so a recycled
pid is never signalled; after 10 s it gets `SIGKILL`. A server that no longer answers is considered
gone and only the record is removed. For `docker`, the container is removed (`docker rm -f`) after
the ownership-label check; a container that no longer exists just drops the record. An unknown name exits with code `1`.

## State directory

`<directory of the pipeline file>/.mallops-deploy/` holds `<name>.json` and `<name>.log` per
deployment (and `<name>.pipeline.yaml` for `docker`). It is per machine and outside the artifact store: add it to `.gitignore`.

## Limits

- **Logs are never rotated:** `<name>.log` grows by appending; truncate or delete it yourself.
- **`std/deploy.local` is Unix only** (process groups and signals); elsewhere it fails with a clear error.
- **`std/deploy.docker` needs a `local` store** (bind-mounted): with `memory` or `object` stores it fails with `needs store: { kind: local }`. The `docker` CLI must be installed and the daemon reachable.
- **HTTP transport only in v0.2:** `std/deploy.local` and `std/deploy.docker` always start `mallops serve` with `--transport http` (even if `serve.transport: grpc` is configured in `mallops.yaml`), because their readiness and liveness probes use HTTP `/ready` and `/health`. Deploying gRPC endpoints is planned for v0.3.
- **Probes are plain HTTP/1.0 `GET`s** with a 2 s timeout, always against `127.0.0.1` when `host` is a wildcard.
- **Same `name`, same record:** two nodes (or pipelines in the same directory) with the same `name` act on the same record; see [Redeploy](#redeploy-and-idempotency).
- **Garbage-collection roots are local to this pipeline and machine:** [`mallops gc`](cli.md#mallops-gc)
  treats every `package` in `.mallops-deploy/*.json` next to `--file` as a root, so deployed packages
  of that pipeline are preserved. Deployments on other machines or from other pipelines sharing the
  same store are not visible to `gc` (register their packages in the model registry if they must be kept).
- **Trusted configuration:** like the rest of `mallops.yaml`, deploy blocks run local programs and
  Docker; see [Security](../security.md).
