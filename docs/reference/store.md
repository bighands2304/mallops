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

## Garbage collection

<!-- md:since 0.2.0 -->

[`mallops gc`](cli.md#mallops-gc) removes unreferenced artifacts from persistent stores (`local` and `object`). It runs in dry-run mode by default; pass `--delete` to modify the store.

- **Roots:** `artifact_produced` events of retained runs (union of `runs/*/lineage.json` in the store and any configured `sqlite` sink, deduplicated by run ID; runs without `run_finished` are always retained), `runs/latest.json`, `package` of every model registry version (all stages), and `package` of every `.mallops-deploy/*.json` record next to `-f`. Manifest `parents` are not followed because packages are self-contained.
- **Cache entries are not roots:** every cached output creates a `cache/*.json` entry, so pinning cache entries would prevent collection. With `--delete`, `mallops gc` removes cache entries that point to missing artifacts (deleted in this run or earlier); runtime cache lookups already treat missing artifacts as a miss.
- **Ghost runs in `mallops runs`:** `mallops gc` keeps `runs/<id>/lineage.json` and `runs/<id>/config.json`. Pruned runs remain visible in `mallops runs list` and `compare`, even though their artifacts are gone (reading their metrics prints a warning per missing artifact).
- **Leftovers:** on `local`, `--delete` purges `.tmp/` entries (interrupted writes or deletes, including read-only directories) older than `--grace` (default `1h`). On `object`, orphaned payload keys without a `manifest.json` are **not** cleaned up by `mallops gc`; use bucket lifecycle rules if needed.
- **No lock (concurrency):** v0.2 does not lock the store between `mallops run` and `mallops gc`. Do **not** run `gc` while a pipeline run is writing to the same store. The `--grace` window protects recently written artifacts only; it does not cover deduplicated `put`s of old artifacts, cache hits, or long single-file writes whose `.tmp/` mtime does not advance.
- **Other machines and pipelines:** see the [deploy limits](deploy.md#limits) for what `gc` cannot see.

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
- On `local`, metadata writes are atomic against a process crash. Only `put_meta_if_absent` and `runs/latest.json`
  are fsynced: after a power loss, other keys (lineage, cache entries, run configs) may be empty or stale on file
  systems without ext4's `auto_da_alloc` (XFS, btrfs).
- Deleting artifacts ([`mallops gc`](cli.md#mallops-gc), [ADR-0013](../adr/0013-store-delete-list-and-cas.md)) is not
  safe while a run writes to the same store (no lock in v0.2). On `object`, a delete racing a `put` of the same
  artifact can leave it committed but incomplete (reported as corrupted until deleted again).
- Leftovers of interrupted writes or deletes are not artifacts and are never listed: `.tmp/stage-*`, `.tmp/del-*` and
  `.tmp/meta-*` on `local` (read-only directories, so a plain `rm -rf` may fail; purged by `mallops gc --delete` once
  older than `--grace`), and payload objects without a manifest on `object` (not managed by `mallops gc`).
