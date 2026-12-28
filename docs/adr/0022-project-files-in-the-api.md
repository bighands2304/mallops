# 0022 — Project files in the control API

- Status: Accepted · 2026-12-28
- Refines: [0014](0014-http-control-api.md) D3 and D5

## Context

The control API reads and writes one file, `mallops.yaml`. The scripts of `std/external`, the requirements and the small data files next to it can be reached only from the disk of the machine mallops runs on ([#272](https://github.com/bighands2304/mallops/issues/272)). A read-only API never returned the content of other files, and writing a script is code execution, the same trust level as writing the pipeline ([ADR-0007](0007-core-contracts-revision.md) D7).

## Decision

- **Opt-in.** `mallops api --files` enables the file endpoints; without it they answer `403 files_disabled`. Writing needs `--allow-write` too.
- **Endpoints.** `GET /v1/files?path=` lists one folder; `GET`, `PUT` and `DELETE /v1/files/content?path=` act on one file. The path is a query parameter, relative to the root, with `/` separators, validated as a `RelPath`.
- **Root.** The folder of the pipeline file, never above it.
- **Excluded.** Never listed, read, written or deleted, and answered like a missing file:
    - every name that starts with `.` (`.git`, `.env`, `.mallops`, `.mallops-deploy`);
    - the configured `local` store and the SQLite lineage file, wherever they are in the root;
    - `*.pem`, `*.key`, `*.p12`, `*.pfx`.

    The list is fixed. Names are compared ignoring case, and on the real path too (Windows short names). When the pipeline file cannot be parsed the store is unknown: the endpoints answer `422 pipeline_invalid`.
- **Links and special files.** Symbolic links are never followed nor listed, in any part of the path; nor are sockets, pipes and devices.
- **Content.** UTF-8 text up to 1 MiB. Other files are listed with their size but not opened.
- **The pipeline file** can be read, but it is written only by `PUT /v1/pipeline`, which validates it.
- **No blind overwrite.** Replacing or deleting a file needs `If-Match` with its hash, creating one needs `If-None-Match: *`. Writes are atomic. A new file creates its missing folders. A folder is deleted only when empty.

## Residual risk

- A secret in a file with an ordinary name (`credentials.json`) is readable. That is why the endpoints need their own flag.
- A local process that swaps a file or folder with a link between the check and the open can redirect one access. Such a process can already write in the project. Closing the gap needs handle-relative access, so a new dependency.
- A change made by another program between the hash check and the rename is lost, as for `PUT /v1/pipeline`.
- A hard link to an outside file, or to an excluded one (a file of the store, `.env`, a key), is not recognizable.

## Considered options

- **No flag of its own**: every read-only API already running would start to expose files. Rejected.
- **A configurable list of exclusions**: one more setting that, when wrong, exposes a secret. Deferred until somebody needs it.
- **Following links that stay in the root**: more cases to get wrong on three systems, for little use. Deferred.
- **Recursive delete, rename, binary upload**: not needed to edit a project. Deferred.

## Consequences

- With `--files` and `--allow-write`, whoever has the token can change the scripts that the pipeline runs.
- Projects that keep their data behind a symbolic link do not see it through the API.
