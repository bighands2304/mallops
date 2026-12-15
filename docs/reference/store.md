---
since: 0.2.0
---

# Artifact stores

The `store:` section of [`mallops.yaml`](../guides/pipeline-yaml.md) picks where artifacts, the cache index,
lineage and `runs/latest.json` live ([SPEC FR-STO-3](../SPEC.md), [ARCHITECTURE §6.1](../ARCHITECTURE.md#61-artifact-store)).

| `kind` | `path` | Notes |
| --- | --- | --- |
| `local` (default) | directory, relative to `mallops.yaml` (default `.mallops`) | Persistent; read-only payloads. |
| `memory` | ignored | Ephemeral: gone when the process exits. `mallops serve` refuses it. |
| `object` <!-- md:since 0.2.0 --> | URL | Remote store on S3, GCS or Azure. |

```yaml
store:
  kind: object
  path: "s3://my-bucket/mallops/churn"   # also gs://bucket/prefix, az://container/prefix
```

## URLs

`s3://bucket/prefix`, `gs://bucket/prefix` and `az://container/prefix`; `memory://` gives an in-process
store for tests (not persistent, so `mallops serve` rejects it). `file://` is not supported: use `kind: local`.
`path` supports `${env:NAME}` interpolation.

A URL with user info (`s3://key:secret@bucket`, anywhere in the URL), a query or a fragment is rejected, and so is a
bucket/container name other than letters, digits, `.`, `-` and `_`. Errors never echo any part of the URL.

## Features

In `mallops-std`, `ObjectArtifactStore` lives in `mallops_std::store`, one Cargo feature per backend:
`store-s3`, `store-gcs`, `store-azure`. In `mallops-cli`, the `store-remote` feature enables all three and is on
by default, so release binaries include them. Without it, `kind: object` fails with a clear error (already at `mallops validate`).
HTTPS uses rustls with the `ring` provider (no OpenSSL, no aws-lc).

## Credentials

Credentials never go in `mallops.yaml`, cache keys or lineage. They come only from the environment and the
provider chain of the [`object_store`](https://docs.rs/object_store) crate: the standard `AWS_*`
(`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT`, …), `GOOGLE_*`
(`GOOGLE_SERVICE_ACCOUNT`, …) and `AZURE_STORAGE_*` variables, plus instance or workload identity where the
backend supports it.

## Behavior

- **Same layout as `local`** under the prefix: `artifacts/<hash>/payload/…`, `artifacts/<hash>/manifest.json`
  and `meta/…` (cache, `runs/<id>/lineage.json`, `runs/latest.json`).
- **Immutable.** `put` is idempotent on an existing id. Payload files are uploaded first and the manifest last:
  the manifest is the commit, so an interrupted upload is never visible as an artifact.
- **Verified.** `fetch` and `mallops store verify` download the payload and recompute the artifact digest; a
  tampered or truncated object is reported as corrupted. `fetch` always writes a local copy.
- A run and its re-run on the same store are a full cache hit.

## Limits

- One payload file is held in memory at a time, and uploads are single requests (no multipart): a file must fit
  in memory and in the backend's single-PUT limit (5 GiB on S3).
- A single `put_meta` is atomic (last write wins), but the `ArtifactStore` rule that a metadata key cannot be a
  prefix of another (`a` vs `a/b`) is checked before writing, so it can race with a concurrent writer of a
  conflicting key; run one pipeline per store prefix at a time.
- `put_meta_if_absent` (used by `mallops models register`) needs a conditional put: on `object` it fails with
  `Unsupported` where the backend lacks one (e.g. S3-compatible servers with `AWS_CONDITIONAL_PUT=disabled`). On
  `local` it publishes with a hard link, so the store directory must be on a filesystem that supports hard links
  (not FAT32/exFAT or some FUSE/NFS mounts).
- No garbage collection of old artifacts yet. The store can already list and delete artifacts
  ([ADR-0013](../adr/0013-store-delete-list-and-cas.md)), with these limits for the coming `mallops gc`:
  deleting is not safe while a run writes to the same store, and on `object` a delete racing a `put` of the same
  artifact can leave it committed but incomplete (reported as corrupted until deleted again).
- Leftovers of interrupted writes or deletes are not artifacts and are never listed: payload objects without a
  manifest on `object`, `.tmp/stage-*`, `.tmp/del-*` and `.tmp/meta-*` on `local` (read-only directories, so a plain `rm -rf` may
  fail).
