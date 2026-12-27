---
since: 0.2.0
---

# Artifact stores

The artifact store holds everything a pipeline produces: artifacts, the cache, run records, the model registry, and
[package signatures](package.md#signing) <!-- md:since 0.3.0 -->.
Choose it with `store:` in [`mallops.yaml`](../guides/pipeline-yaml.md).

| `kind` | `path` | |
|---|---|---|
| `local` (default) | folder, relative to `mallops.yaml` (default `.mallops`) | persistent |
| `memory` | ignored | lost when the command ends: for tests. `serve`, `models`, `runs`, `gc` refuse it |
| `object` <!-- md:since 0.2.0 --> | `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix` | remote |

```yaml
store:
  kind: object
  path: "s3://my-bucket/mallops/churn"
```

Artifacts are **immutable** and named by the hash of their content: the same output is stored once, and
`mallops store verify <id>` detects any change.

## Remote stores

- **Credentials** never go in `mallops.yaml`. They come from the usual environment variables (`AWS_*` such as
  `AWS_ACCESS_KEY_ID`, `AWS_REGION`, `AWS_ENDPOINT`; `GOOGLE_*`; `AZURE_STORAGE_*`) or the machine's identity.
- **URLs** with user and password, a query string or a fragment are refused. `file://` is not supported: use `kind: local`.
- The layout is the same as `local`. An interrupted upload never leaves a half-written artifact; downloads are verified.
- Each file is uploaded in a single request: a file must fit in memory and below the service limit (5 GiB on S3).
- `mallops models register` needs conditional writes; some S3-compatible servers lack them.

The `object` kind is in the CLI by default (feature `store-remote`; in `mallops-std`: `store-s3`, `store-gcs`, `store-azure`).

## Garbage collection

<!-- md:since 0.2.0 -->

Artifacts are never deleted automatically. [`mallops gc`](cli.md#mallops-gc) removes the ones no longer needed:

```bash
mallops gc --keep-last 10            # preview
mallops gc --keep-last 10 --delete
```

An artifact is kept if it belongs to a kept run, to the last successful run, to a model registry version, or to a
deployment of this pipeline folder.

- **Never run `gc` while a pipeline is running on the same store**: `gc` takes no lock. Do not use it
  while `mallops api --triggers` is active.
- Recent artifacts (`--grace`, default 1 hour) are never deleted.
- Deleted runs still appear in `mallops runs`, without their artifacts.
- The signatures of deleted artifacts are removed too <!-- md:since 0.3.0 -->.
- On `local`, `--delete` also cleans up leftovers of interrupted writes. On `object`, such leftovers are not removed:
  use the bucket's lifecycle rules.

## Notes

- On `local`, the store folder must support hard links (not FAT32/exFAT or some network mounts) for `mallops models register`.
- Different pipelines can run at the same time on one store. Do not run the same pipeline twice at once: a `local`
  store [refuses it](cli.md#mallops-run), `memory` and `object` stores do not lock.
- `runs/latest.json` is one per store: the last successful run overwrites it, whatever its pipeline.
