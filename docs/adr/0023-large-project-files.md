# 0023 — Project files of any type and size

- Status: Accepted · 2026-12-28
- Refines: [0022](0022-project-files-in-the-api.md)

## Context

[ADR-0022](0022-project-files-in-the-api.md) limits project files to UTF-8 text up to 1 MiB. The data of a pipeline (Parquet files, images, models, large CSV files) is mostly neither: it can be put in the project only from the disk of the machine, and a binary file cannot be deleted through the API, having no hash ([#279](https://github.com/bighands2304/mallops/issues/279)).

## Decision

- **Creating** (`PUT` with `If-None-Match: *`) accepts any bytes, with no size limit: whoever may write can already run code, and a full disk is an error (`507 insufficient_storage`), not a crash. Every other request keeps its 1 MiB limit.
- **The body goes to disk as it arrives**, hashed on the way with `mallops_core::Hasher` (new: the incremental form of `Digest::hash`), into a hidden temporary file in the deepest folder of the target that exists. Nothing else waits for it: the write lock is taken only when the body is complete, and the checks made then are the ones that count. The same checks run first too, so that what can be refused is refused before the body.
- **The name** is then taken with an empty file, as before, and the temporary file is renamed over it: for that instant the name holds an empty file, and after it the whole content.
- **A failed upload leaves nothing**: cut (`400 upload_incomplete`), silent for 60 s (`408 upload_timeout`), server stopping (`503 shutting_down`), name taken meanwhile (`409 file_exists`). Only a process that is killed (`kill -9`, power loss) can leave the temporary file behind, and between the two steps above the empty file and its new folders.
- **Deleting** accepts `If-Match: *`: the file whatever its content, without reading it. Replacing and reading stay as in ADR-0022.

## Residual risk

- While an upload is in progress its temporary file makes its folder not empty: deleting that folder answers `409 directory_not_empty`. An orphaned one is hidden from the API and must be removed from the disk.
- One token holder can fill the disk, or keep many uploads open by sending a little at a time.

## Considered options

- **A configurable size limit**: protects from mistakes, not from who has the token. Deferred.
- **Resumable uploads**: need a protocol and state kept between requests. Deferred.
- **`multipart/form-data`**: needs a new feature of the HTTP library, and one file per request needs no framing. Rejected.
- **Download**: reading binary or large files is a separate need. Deferred.

## Consequences

- A project can be filled with its data through the API.
- The hash of a binary or large file is known only from the answer that created it.
