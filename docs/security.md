# Security

mallops does not sandbox anything. A pipeline runs with your user's permissions, like a build script.
To run code or models you do not trust, use a container, a VM or a separate unprivileged user.

## What is trusted

| | Runs code? | Isolated? |
|---|---|---|
| `mallops.yaml` | yes: `mallops run` and `mallops api --triggers` execute its blocks (including polling sources for `triggers.new_data`) | no |
| Rust blocks, `std/external` commands, deploy blocks | yes | no |
| `smartcore-*`, `onnx` models | no: data only | n/a |
| `sklearn-pickle` models | **yes**, when loaded | no |

Only run pipelines and stores you trust.

`mallops validate`, `mallops graph`, `mallops blocks list` and `mallops store verify` never run blocks or other programs,
so they are safe to use on a pipeline you are reviewing.

## Models that execute code

Pickle, joblib and TorchScript files can run arbitrary code when loaded.

- `mallops serve` refuses them unless you pass `--trust-unsafe-flavors`.
- `mallops run` (evaluate, batch predictions) loads them without asking: the pipeline is trusted.

Prefer data-only formats: `smartcore-*` or `onnx`.

!!! warning "kNN and k-means models contain training data"
    `smartcore-knn-*` models store every training row, and `smartcore-kmeans` the cluster of every row.
    Do not distribute them if the training data is sensitive.

## Signed packages

<!-- md:since 0.3.0 -->

With [`--require-signature`](reference/package.md#signing), `mallops serve` and `mallops-edge serve` load only packages
signed with a key you trust. Know the limits:

- **A signature vouches for a package, not for which package is served.** Whoever can write to the store can make the
  server load another package signed with the same key: an older one, or one of another model. Serve an explicit
  package id, or use one key per model or environment.
- **Sign only what you trust**: right after `mallops run`, before the store is copied or shared.
- **Revoking is removing the key** from the public key file and restarting the server. Deleting a signature is not a
  revocation.
- Only `serve` checks signatures. `mallops run` does not, and the [deploy blocks](reference/deploy.md) start servers
  without requiring them.
- A signature does not make a model safe to load: models that run code still need `--trust-unsafe-flavors`.

## Secrets

Use `${secret:NAME}` (value from `MALLOPS_SECRET_NAME`) for tokens and passwords: see
[Pipeline YAML](guides/pipeline-yaml.md#environment-variables-and-secrets). Secrets are never written to the store,
the cache, the lineage or the logs.

!!! warning "Never put secrets in `${env:…}`"
    `${env:NAME}` values are recorded with the run: they appear in `mallops runs` and are sent to MLflow.

## Exposing `mallops serve`

`mallops serve` has no TLS, no rate limiting and no slow-client protection. It listens on `127.0.0.1` by default:
keep it there, or on a private network, behind a reverse proxy (nginx, Caddy, Envoy, a cloud load balancer) that
handles TLS, limits and authentication. If it listens on any other address, also enable `--auth-token-secret`.

```nginx
server {
    listen 443 ssl http2;
    server_name infer.example.com;
    ssl_certificate     /etc/ssl/certs/infer.pem;
    ssl_certificate_key /etc/ssl/private/infer.key;

    client_max_body_size 10m;
    client_header_timeout 10s;
    client_body_timeout 15s;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_read_timeout 35s;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

`/health`, `/ready` and the gRPC health service do not require the token, so probes keep working. `GET /metrics`
(Prometheus) and `GET /monitor` (column names and drift shares) follow the token like `/predict`. With gRPC or MQTT, `--metrics-port` opens a second, plain HTTP port that serves
only `/metrics` and `/monitor`: do not expose it either, and give your scraper the token. Over MQTT, inference clients are authenticated and authorized by the broker (`mqtts://` and broker ACLs; see [`mallops serve` security](reference/serve.md#security)).
Request and response bodies are never logged.

## Retrain alerts

`POST /v1/triggers/alert` of `mallops api` starts a run, so it runs the code of your pipeline.

- It needs the API token, `--triggers` and `triggers.alerts: true` in the file.
- There is one token for the whole API: whoever sends alerts can also read it. Use a process with `--triggers` and
  without `--allow-write`.
- `mallops serve --on-drift` sends a token only over `https`, or `http` on a loopback host. The request holds the
  package id and column names, never values.
- With `triggers.new_data: true`, `mallops api --triggers` calls each source block's `cache_policy` every 60 s (reading
  configured files, resolving secrets, or making remote requests) even before a run starts: this carries the same trust
  level as `mallops run`.

## Reporting a vulnerability

See [`SECURITY.md`](https://github.com/bighands2304/mallops/blob/dev/SECURITY.md).
