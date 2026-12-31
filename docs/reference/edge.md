---
since: 0.3.0
---

# `mallops-edge`

A small program for devices: it serves a package that was built elsewhere with `mallops run`, over HTTP or MQTT
(gRPC with the [`serve-grpc` feature](#build)).
It contains no training code and cannot run pipelines.

```bash
mallops-edge -f edge.yaml serve
```

## Build

From a clone of the repository:

```bash
cargo build --release -p mallops-edge      # target/release/mallops-edge
```

gRPC is not in the standard build. To add it: `cargo build --release -p mallops-edge --features serve-grpc`.

To cross-compile, for example for a 64-bit ARM Linux device from a Linux machine, install the Rust target and a
cross C compiler, then name the linker:

```bash
rustup target add aarch64-unknown-linux-gnu
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc
cargo build --release -p mallops-edge --target aarch64-unknown-linux-gnu
```

For 32-bit ARM use `armv7-unknown-linux-gnueabihf` and `arm-linux-gnueabihf-gcc`. The result uses the system C
library (glibc): build against a version that is not newer than the one on the device.

## Set up the device

Copy three things:

1. the `mallops-edge` binary;
2. the store directory of the pipeline (`.mallops/` by default), which holds the package and `runs/latest.json`;
3. a file written for the device.

```yaml
# edge.yaml
version: 1
name: churn              # same as the pipeline that built the package
blocks: {}
store:
  path: ./.mallops       # relative to this file
serve:
  package: package.package   # <block>.<output> of that pipeline
```

If `name` differs, `runs/latest.json` is ignored and the server does not start. You can use the pipeline's own
`mallops.yaml` instead, but then every `${env:…}` it mentions must be set on the device, even those only training
needs. <!-- md:since 0.3.0 --> A file with [`build` or `inference`](../guides/pipeline-yaml.md#build-and-inference) needs only the variables of `store.path`:
copy it as it is.

To pick the package yourself, pass its id or a [registry model](models.md). The `name` and `runs/latest.json` do not
matter then:

```bash
mallops-edge -f edge.yaml serve <PACKAGE_ID>
mallops-edge -f edge.yaml serve model:churn@production
```

## Inference graph

<!-- md:since 0.3.0 -->

A package of the [`inference` section](package.md#package-of-the-inference-section) is served as by
[`mallops serve`](serve.md#inference-graph), including the
[rules of `std/validate.tabular` on live requests](validate.md#on-live-requests). In the device file, put `inference: {}` instead of `serve:`:

```yaml
version: 1
name: churn
blocks: {}
store:
  path: ./.mallops
inference: {}            # serve `inference.package` of the latest run
```

```bash
mallops-edge -f edge.yaml serve --host 0.0.0.0
```

The source of the package decides the protocol. A package with `std/source.grpc` stops the standard build with
``this build cannot run `std/source.grpc` ``: [build with `serve-grpc`](#build). A package that uses variables, secrets,
connections or TLS files of the device needs `--trust-package-io`: see [Permissions](serve.md#permissions). Graph
packages cannot be [signed](package.md#signing) yet.

## Signed packages

To run only packages you [signed](package.md#signing) on the build machine, copy the public key file to the device and
pass it to `serve`:

```bash
mallops-edge -f edge.yaml serve --require-signature signing.pub.pem
```

| Flag | Meaning |
|---|---|
| `--require-signature FILE` | load only packages signed by one of the public keys in `FILE` |

The signatures must reach the device too. Copying the whole store directory is enough; if you copy only parts, include
`signatures/<id>/` from the store metadata (`.mallops/meta/signatures/<id>/`).

## HTTP

```bash
mallops-edge -f edge.yaml serve --host 0.0.0.0 --auth-token-secret API_TOKEN   # token: MALLOPS_SECRET_API_TOKEN
curl -s http://<device>:8080/predict -H "Authorization: Bearer $MALLOPS_SECRET_API_TOKEN" \
  -H 'Content-Type: application/json' -d '{"age": 42, "tenure": 12}'
```

Without `--host` the server is reachable only from the device itself.

## MQTT

Replace the `serve:` section, then run `mallops-edge -f edge.yaml serve`:

```yaml
serve:
  package: package.package
  transport: mqtt
  mqtt:
    connection:
      url: mqtts://broker.local:8883
      client_id: edge-01
      username: edge
      password_secret: MQTT_PASSWORD      # MALLOPS_SECRET_MQTT_PASSWORD
    request_topic: sensors/+/readings
    response_topic: predictions/{topic.1}
```

## Options

| Option | Meaning |
|---|---|
| `-f`, `--file FILE` | the device file (default `mallops.yaml`) |
| `-v`, `--verbose` | debug logs |
| `serve …` | same arguments as [`mallops serve`](serve.md#options), except those listed under [Limits](#limits) |

Endpoints, MQTT topics, metrics, input drift and reload on `SIGHUP` work as described for
[`mallops serve`](serve.md). After copying a new store to the device, `SIGHUP` switches to the new package.

## Limits

| Not available | Note |
|---|---|
| remote or in-memory stores | only an existing `local` store |
| gRPC, in the standard build | `--transport grpc`, `transport: grpc` and `std/source.grpc` are refused; [build with `serve-grpc`](#build) |
| `--on-drift`, `--on-drift-token-secret` | `GET /monitor` still shows drift |
| models that run code (`sklearn-pickle`) | no Python worker, so `--trust-unsafe-flavors` does not help; use `smartcore-*` or `onnx` models |
| `mallops run` and training | build the package on another machine |
