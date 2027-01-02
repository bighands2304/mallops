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
| `std/deploy.docker` | a container running `mallops serve` | `docker`, a `local` store, an image with `mallops` ≥ 0.2.0 (≥ 0.3.0 for an `inference:` package or `trust_package_io`) |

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
| `transport` <!-- md:since 0.3.0 --> | both | `serve.transport` if `http` or `grpc`, else `http` | `http` or `grpc` (packages of `std/package` only; an error with an `inference:` package, whose source sets the transport) |
| `auth_token_secret` | both | none | as `mallops serve --auth-token-secret`: the token comes from `MALLOPS_SECRET_<NAME>` (set it for `mallops api` too, to read [metrics](api.md#deployment-metrics)) |
| `trust_unsafe_flavors` | both | `false` | as `mallops serve --trust-unsafe-flavors` |
| `trust_package_io` <!-- md:since 0.3.0 --> | both | `false` | as `mallops serve --trust-package-io`: allow an `inference:` package to use `env` variables, secrets, connections or TLS files of this machine |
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
- **Something changed** (new package, port, image, token, `trust_unsafe_flavors`, `trust_package_io`…): the old deployment
  is stopped and a new one is started. So: retrain, run the pipeline, and the new model is live.
- **If only the value of an environment variable or secret changes**, the server is not restarted because the record stores
  only names, never values. Run `mallops deploy stop <name>` and `mallops run` again to pick up the new value.
- <!-- md:since 0.3.0 --> **A [package of the `inference` section](package.md#package-of-the-inference-section)** (`package: inference.package`):
  the transport comes from the package's source (`std/source.http` or `std/source.grpc`), so do not set `with.transport`
  (`serve.transport` does not apply either). Before stopping the running server, the block checks the manifest, source,
  permissions (`trust_unsafe_flavors` and `trust_package_io`), loads and verifies the package, and checks that every
  required `env` variable and secret is set (and, with Docker, that the package has no host TLS files). If any check
  fails, the running server is left untouched.
- **Start failure**: the half-started server is removed, no record is written, and the error shows the last lines of its log.
- The block checks it is talking to **its own** server (by process id or container label), never to something else
  already on that port, and it never removes a container it did not create.
- Environment variables and secrets reach the server by name only, never on the command line, in the record, or in logs:
  `std/deploy.local` keeps only the needed `MALLOPS_SECRET_*` variables in the server's environment, and
  `std/deploy.docker` forwards names with `-e NAME` without values.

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

- Only HTTP and gRPC can be deployed: with `serve.transport: mqtt`, the deploy blocks still start an HTTP server; an
  `inference:` package with any source other than `std/source.http` or `std/source.grpc` is refused before touching the
  running server.
- `std/deploy.docker` refuses `inference:` packages that declare host TLS files (`tls_files`).
- The deploy blocks do not require [signed packages](package.md#signing): to require them, start `mallops serve` yourself.
- `std/deploy.docker` mounts the local store read-only into the container, so it needs `store: { kind: local }`.
- [`mallops gc`](cli.md#mallops-gc) keeps the packages deployed from this pipeline folder only. Packages deployed from
  other machines or folders on a shared store are not protected: register them in the [model registry](models.md).
- Like the rest of `mallops.yaml`, deploy blocks start programs on your machine: use only pipelines you trust.
