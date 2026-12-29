---
since: 0.2.0
---

# `std/deploy.local` and `std/deploy.docker`

<!-- md:feature deploy-local -->
<!-- md:feature deploy-docker -->
<!-- md:experimental -->
<!-- md:changed 0.3.0 --> block version `0.2.0`

Start [`mallops serve`](serve.md) as the last step of a pipeline, so `mallops run` ends with a live endpoint.
The block waits until the server is ready, then the run ends and the server keeps running.

| Block | Starts | Needs |
|---|---|---|
| `std/deploy.local` | a background `mallops serve` process on this machine | Unix |
| `std/deploy.docker` | a container running `mallops serve` | `docker`, a `local` store, an image with `mallops` ≥ 0.2.0 |

`std/deploy.docker` runs an image you provide; mallops does not build images yet (planned for v0.5).

```yaml
deploy:
  use: std/deploy.local
  in: { package: package.package }
  with: { name: churn, port: 8080 }
```

```yaml
deploy:
  use: std/deploy.docker
  in: { package: package.package }
  with:
    name: churn
    image: ubuntu:24.04
    mallops_bin: /usr/local/bin/mallops   # or an image that already has mallops in PATH
    auth_token_secret: SERVE_TOKEN
```

To serve over [gRPC](serve.md#grpc) instead of HTTP <!-- md:since 0.3.0 -->:

```yaml
deploy:
  use: std/deploy.local
  in: { package: package.package }
  with: { name: churn, port: 8080, transport: grpc }   # endpoint: grpc://127.0.0.1:8080
```

If your pipeline already has `serve.transport: grpc`, the deploy blocks now start a gRPC server, not an HTTP one
<!-- md:changed 0.3.0 -->. To stay on HTTP, set `with: { transport: http }`.

## `with:`

| Field | Blocks | Default | Description |
|---|---|---|---|
| `name` | both | required | deployment name (`a-z`, `0-9`, `_`, `-`, up to 63): used to redeploy and to stop |
| `host` | both | `127.0.0.1` | address to listen on |
| `port` | both | `8080` | port (not `0`) |
| `transport` <!-- md:since 0.3.0 --> | both | `serve.transport` if `http` or `grpc`, else `http` | `http` or `grpc` |
| `auth_token_secret` | both | none | as `mallops serve --auth-token-secret`: the token comes from `MALLOPS_SECRET_<NAME>` (set it for `mallops api` too, to read [metrics](api.md#deployment-metrics)) |
| `trust_unsafe_flavors` | both | `false` | as `mallops serve --trust-unsafe-flavors` |
| `ready_timeout_secs` | both | `60` | how long to wait for the server to be ready |
| `image` | docker | required | image to run |
| `mallops_bin` | docker | none | host `mallops` binary to mount in the container (must match the image's libc) |

Output: `deployment`, a JSON record also saved as `.mallops-deploy/<name>.json` next to the pipeline:

```json
{ "target": "local", "name": "churn", "package": "<artifact-id>", "endpoint": "http://127.0.0.1:8080", "pid": 12345 }
```

With gRPC, `endpoint` is `grpc://host:port` <!-- md:since 0.3.0 -->. For Docker the record has `container` and `image` instead of `pid`.

## How it behaves

- **Always runs**: the block is never cached.
- **Nothing changed**: if a deployment with the same `name` is already serving the same package with the same settings,
  it is left alone.
- **Something changed** (new package, port, image, token…): the old deployment is stopped and a new one is started.
  So: retrain, run the pipeline, and the new model is live.
- <!-- md:since 0.3.0 --> **A [package of the `inference` section](package.md#package-of-the-inference-section)** cannot be
  deployed yet: the block fails and the running server is left as it is.
- **Start failure**: the half-started server is removed, no record is written, and the error shows the last lines of its log.
- The block checks it is talking to **its own** server (by process id or container label), never to something else
  already on that port, and it never removes a container it did not create.
- Secrets reach the server through the environment: never on the command line or in the record.

## Listing and stopping

See what is deployed, and whether each server is still up, with [`mallops deploy list`](cli.md#mallops-deploy-list).
The control API also reads the [requests and drift](api.md#deployment-metrics) of a deployment <!-- md:since 0.3.0 -->.

```bash
mallops deploy stop churn
```

Stops the server (local: `SIGTERM`, then `SIGKILL` after 10 s) or removes the container, and deletes the record.

## Files

`.mallops-deploy/` next to the pipeline file holds `<name>.json`, `<name>.log` (local server output, never rotated)
and, for Docker, `<name>.pipeline.yaml`. It belongs to this machine: add it to `.gitignore`.

## Limits

- No MQTT deploy: with `serve.transport: mqtt`, the deploy blocks still start an HTTP server.
- The deploy blocks do not require [signed packages](package.md#signing): to require them, start `mallops serve` yourself.
- `std/deploy.docker` mounts the local store read-only into the container, so it needs `store: { kind: local }`.
- [`mallops gc`](cli.md#mallops-gc) keeps the packages deployed from this pipeline folder only. Packages deployed from
  other machines or folders on a shared store are not protected: register them in the [model registry](models.md).
- Like the rest of `mallops.yaml`, deploy blocks start programs on your machine: use only pipelines you trust.
