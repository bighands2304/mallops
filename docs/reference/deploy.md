---
since: 0.2.0
---

# `std/deploy.local` and `std/deploy.docker`

<!-- md:feature deploy-local -->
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
| `host` | both | `127.0.0.1` | Bind address (docker: host side of the published port). |
| `port` | both | `8080` | Port; `0` is rejected (the endpoint must be known). |
| `trust_unsafe_flavors` | both | `false` | Same as `mallops serve --trust-unsafe-flavors`. |
| `auth_token_secret` | both | none | Name of the secret holding the bearer token, as in `serve`; resolved with `${secret:…}` rules, never written to the record. |
| `ready_timeout_secs` | both | `60` | How long to wait for `GET /ready`. |
| `image` | docker | required | Image that has `mallops` in its `PATH`. |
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

`pid` is set for `local`; `docker` records the `container` instead.

## Behavior

### `std/deploy.local`

1. Runs `mallops -f <pipeline> serve <package> --host H --port P …` in its own process group, with
   stdin closed and stdout/stderr appended to `.mallops-deploy/<name>.log`. The process outlives
   `mallops run`.
2. Polls `GET /ready` until it returns `200`, the child exits, or `ready_timeout_secs` elapses. On
   failure the process group is killed, no record is written and the error carries the last ~20
   lines of the log.
3. Checks via `/health` that the answering server is the child it started (its `pid`), so a foreign
   server already on the port is never mistaken for the deployment.

### `std/deploy.docker`

Runs `docker run -d` named `mallops-<name>-<hash>`, publishing `host:port` to port `8080` in the
container, with the local artifact store bind-mounted read-only at `/store` and a generated pipeline
file (store only) mounted read-only. The container carries a `mallops.deploy` label derived from the
state directory; before removing any container the block inspects the label and refuses to touch one
that does not match. A failed start removes the container and reports the tail of `docker logs`.
With `auth_token_secret` the secret is passed as `-e MALLOPS_SECRET_<NAME>` without a value on the
command line.

## Redeploy and idempotency

- Same `name`, record present, and `/health` shows the same package and the same pid (or container)
  → nothing is restarted; the existing record is returned.
- Otherwise the old deployment is stopped and a new one started, so promoting a new package and
  re-running the pipeline replaces the server.
- Two nodes with the same `name` act on the same record; give each deployment a unique name.

## Stopping: `mallops deploy stop <name>`

```bash
mallops deploy stop churn
```

See [`mallops deploy`](cli.md#mallops-deploy). For `local`, the process group receives `SIGTERM` only
if `/health` reports the recorded `pid` (and the same package, or `null` while loading), so a recycled
pid is never signalled; after 10 s it gets `SIGKILL`. A server that no longer answers is considered
gone and only the record is removed. An unknown name exits with code `1`.

## State directory

`<directory of the pipeline file>/.mallops-deploy/` holds `<name>.json` and `<name>.log` per
deployment. It is per machine and outside the artifact store: add it to `.gitignore`.

## Limits

- **Logs are never rotated:** `<name>.log` grows by appending; truncate or delete it yourself.
- **`std/deploy.local` is Unix only** (process groups and signals); elsewhere it fails with a clear error.
- **`std/deploy.docker` needs a `local` store** (bind-mounted); other store kinds are rejected.
- **Same `name`, same record:** see [Redeploy](#redeploy-and-idempotency).
- **Deployed packages are not garbage-collection roots** (`mallops gc`, [#130](https://github.com/bighands2304/mallops/issues/130)):
  a package served only by a deployment can be collected unless it is also reachable from a run, the
  cache or the registry.
- **Trusted configuration:** like the rest of `mallops.yaml`, deploy blocks run local programs and
  Docker; see [Security](../security.md).
