//! `/v1/files` and `/v1/files/content` (ADR-0022, issue #272): the files of the project, the
//! folder of the pipeline file. [`Project::resolve`] is the only way from a client path to a
//! real one; excluded files and links are answered like missing ones.

use std::fs::Metadata;
use std::io::{Read as _, Write as _};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode, header};
use futures_util::stream::{Stream, StreamExt as _};
use mallops_core::config::LineageConfig;
use mallops_core::{CancelToken, Digest, Hasher, RelPath};

use super::{
    Api, ApiError, TempFile, blocking, blocking_async, declares_too_much, header_value,
    if_match_required, load_config, payload_too_large, percent_decode, write_atomic,
};
use crate::run::{StoreKind, base_dir, parse_sqlite_path, parse_store_kind};

/// Largest file whose content is returned.
const MAX_FILE: u64 = 1 << 20;

/// Most entries of one listing.
const MAX_ENTRIES: usize = 10_000;

/// How long an upload may send nothing before it is dropped.
const UPLOAD_IDLE: Duration = Duration::from_secs(60);

/// `GET /v1/files`.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct FileListReport {
    /// The listed folder; empty for the root.
    path: String,
    /// Folders first, then by name.
    entries: Vec<FileEntry>,
    /// Whether the folder has more than 10000 entries.
    truncated: bool,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct FileEntry {
    name: String,
    kind: FileKind,
    /// Bytes of a file; `null` for a folder.
    size: Option<u64>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
enum FileKind {
    File,
    Directory,
}

/// `GET /v1/files/content`.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct FileContentReport {
    path: String,
    content: String,
    /// BLAKE3 of the file bytes.
    hash: String,
}

/// `PUT /v1/files/content`.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct FileWriteReport {
    path: String,
    /// BLAKE3 of the file as written.
    hash: String,
}

/// The root of the project and what is never served from it, read at each request.
struct Project {
    /// Canonical folder of the pipeline file.
    root: PathBuf,
    /// Real paths of the local store and of the SQLite database, case folded.
    excluded: Vec<PathBuf>,
    /// Device and inode of the excluded paths that exist: the same file under another name.
    ids: Vec<(u64, u64)>,
    /// The pipeline file, and its target if it is a link, case folded.
    pipeline: [PathBuf; 2],
    pipeline_id: Option<(u64, u64)>,
}

/// A client path that passed every check.
struct Resolved {
    /// Real path, which may not exist yet.
    path: PathBuf,
    /// `None` if nothing is there.
    meta: Option<Metadata>,
    /// The deepest folder above `path` that exists (the root for the root itself).
    dir: PathBuf,
}

impl Project {
    /// `422 pipeline_invalid` when the store or the lineage database cannot be known.
    fn open(file: &Path) -> Result<Self, ApiError> {
        let cfg = load_config(file, true).map_err(|mut e| {
            // The message of `load_config` carries the path of the file.
            e.message = match e.code {
                "pipeline_invalid" => "the pipeline file is invalid",
                "pipeline_not_found" => "the pipeline file is missing",
                _ => "cannot read the pipeline file",
            }
            .to_owned();
            e
        })?;
        let unknown = || {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "pipeline_invalid",
                "the store or the lineage database of the pipeline cannot be determined",
            )
        };
        let kind = parse_store_kind(&cfg.store.kind).map_err(|_| unknown())?;
        let root = base_dir(file)
            .canonicalize()
            .map_err(|_| ApiError::internal("cannot open the project folder"))?;
        // An unset variable stays `${env:…}` (unknown path); SQLite reads `file:` as a URI.
        let real = |p: &str| {
            if p.contains("${env:") || p.starts_with("file:") {
                return Err(unknown());
            }
            Ok(real_path(&root.join(p), 40))
        };
        let mut excluded = Vec::new();
        if matches!(kind, StoreKind::Local) {
            excluded.push(real(&cfg.store.path)?);
        }
        if let LineageConfig::Sinks(sinks) = &cfg.lineage {
            // An unset variable as the name: it may well be `sqlite`.
            if sinks.iter().any(|s| s.sink.contains("${env:")) {
                return Err(unknown());
            }
            for sink in sinks.iter().filter(|s| s.sink == "sqlite") {
                let db = parse_sqlite_path(&cfg, &sink.with).map_err(|_| unknown())?;
                let db = real(&db.to_string_lossy())?;
                for suffix in ["", "-wal", "-shm", "-journal"] {
                    let mut name = db.clone().into_os_string();
                    name.push(suffix);
                    excluded.push(real_path(Path::new(&name), 40));
                }
            }
        }
        let pipeline = root.join(file.file_name().unwrap_or_default());
        Ok(Self {
            pipeline: [fold(&pipeline), fold(&real_path(&pipeline, 40))],
            pipeline_id: file.metadata().ok().and_then(|m| id(&m)),
            ids: excluded
                .iter()
                .filter_map(|p| id(&p.metadata().ok()?))
                .collect(),
            excluded: excluded.iter().map(|p| fold(p)).collect(),
            root,
        })
    }

    /// The metadata of `path`, `None` if nothing is there; `404` for an excluded path, a link, a
    /// special file, or a path that is not the real one (junction, Windows short name).
    fn check(&self, path: &Path) -> Result<Option<Metadata>, ApiError> {
        let folded = fold(path);
        if self.excluded.iter().any(|x| folded.starts_with(x)) {
            return Err(not_found());
        }
        let meta = match path.symlink_metadata() {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(not_found()),
        };
        if id(&meta).is_some_and(|i| self.ids.contains(&i)) {
            return Err(not_found());
        }
        let real = path.canonicalize().is_ok_and(|c| fold(&c) == folded);
        // Of `symlink_metadata`: a link is neither a file nor a directory.
        if !(meta.is_file() || meta.is_dir()) || !real {
            return Err(not_found());
        }
        Ok(Some(meta))
    }

    /// The real path of `rel` (`None`: the root), checked at every component. The last
    /// components may not exist.
    fn resolve(&self, rel: Option<&RelPath>) -> Result<Resolved, ApiError> {
        let mut path = self.root.clone();
        let mut dir = path.clone();
        let mut meta = self.check(&path)?;
        for name in rel.into_iter().flat_map(|r| r.as_str().split('/')) {
            if hidden(name) || meta.as_ref().is_some_and(|m| !m.is_dir()) {
                return Err(not_found());
            }
            if meta.is_some() {
                dir.clone_from(&path);
            }
            path.push(name);
            meta = self.check(&path)?;
        }
        Ok(Resolved { path, meta, dir })
    }

    /// `409 use_pipeline_endpoint` for the pipeline file, whatever the name it is reached with.
    fn refuse_pipeline(&self, target: &Resolved) -> Result<(), ApiError> {
        let same = self.pipeline.contains(&fold(&target.path))
            || (target.meta.as_ref().and_then(id)).is_some_and(|i| self.pipeline_id == Some(i));
        if same {
            let msg = "the pipeline file is written with `PUT /v1/pipeline` and never deleted";
            return Err(conflict("use_pipeline_endpoint", msg));
        }
        Ok(())
    }
}

/// `p` with `..` and the links resolved, as far as it exists (a dangling link is followed too).
fn real_path(p: &Path, hops: u8) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(name) => {
                out.push(name);
                if let Ok(real) = out.canonicalize() {
                    out = real;
                } else if let Ok(to) = std::fs::read_link(&out)
                    && hops > 0
                {
                    out.pop();
                    out = real_path(&out.join(to), hops - 1);
                }
            }
            c => out.push(c),
        }
    }
    out
}

/// Names are compared ignoring case.
fn fold(p: &Path) -> PathBuf {
    PathBuf::from(p.to_string_lossy().to_lowercase())
}

#[cfg(unix)]
fn id(meta: &Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    Some((meta.dev(), meta.ino()))
}

/// No file identity in the standard library here: only the names are compared.
#[cfg(not(unix))]
fn id(_: &Metadata) -> Option<(u64, u64)> {
    None
}

/// Names that are never served (ADR-0022).
fn hidden(name: &str) -> bool {
    let name = name.to_lowercase();
    name.starts_with('.')
        || [".pem", ".key", ".p12", ".pfx"]
            .iter()
            .any(|ext| name.ends_with(ext))
}

/// One message for missing, excluded and links: it must not tell which.
fn not_found() -> ApiError {
    let msg = "file or folder not found";
    ApiError::new(StatusCode::NOT_FOUND, "file_not_found", msg)
}

fn conflict(code: &'static str, msg: &str) -> ApiError {
    ApiError::new(StatusCode::CONFLICT, code, msg)
}

fn not_text() -> ApiError {
    let msg = "not a UTF-8 text file";
    ApiError::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, "not_text", msg)
}

fn invalid_path() -> ApiError {
    let msg = "`path` must be a relative path with `/` separators, without `.` or `..`";
    ApiError::new(StatusCode::BAD_REQUEST, "invalid_path", msg)
}

fn too_large() -> ApiError {
    let msg = format!("file larger than {MAX_FILE} bytes");
    ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "file_too_large", msg)
}

/// The decoded `path` query parameter (form encoding), empty if missing.
fn path_param(query: Option<&str>) -> Result<String, ApiError> {
    let mut given = query
        .unwrap_or_default()
        .split('&')
        .filter(|kv| *kv == "path" || kv.starts_with("path="));
    let raw = given
        .next()
        .and_then(|kv| kv.strip_prefix("path="))
        .unwrap_or_default();
    if given.next().is_some() {
        return Err(invalid_path());
    }
    percent_decode(&raw.replace('+', " ")).ok_or_else(invalid_path)
}

/// `GET /v1/files?path=`: one folder.
pub(super) async fn list(
    State(api): State<Arc<Api>>,
    RawQuery(q): RawQuery,
) -> Result<Json<FileListReport>, ApiError> {
    let path = path_param(q.as_deref())?;
    let file = api.file.clone();
    blocking(move || list_dir(&file, path).map(Json)).await?
}

fn list_dir(file: &Path, path: String) -> Result<FileListReport, ApiError> {
    let rel = (!path.is_empty())
        .then(|| RelPath::parse(&path).map_err(|_| invalid_path()))
        .transpose()?;
    let project = Project::open(file)?;
    let dir = project.resolve(rel.as_ref())?;
    if !dir.meta.ok_or_else(not_found)?.is_dir() {
        let msg = "not a folder: read it with `/v1/files/content`";
        return Err(ApiError::new(StatusCode::CONFLICT, "not_a_directory", msg));
    }
    let failed = |_| ApiError::internal("cannot list the folder");
    // `(is a file, name)`: the order of the answer.
    let mut names: Vec<(bool, String)> = std::fs::read_dir(&dir.path)
        .map_err(failed)?
        .filter_map(|e| {
            let e = e.ok()?;
            let kind = e.file_type().ok()?;
            // Links and special files are never listed.
            if !(kind.is_file() || kind.is_dir()) {
                return None;
            }
            let name = e.file_name().into_string().ok()?;
            (!hidden(&name) && RelPath::parse(&name).is_ok()).then_some((kind.is_file(), name))
        })
        .collect();
    names.sort_unstable();
    let (mut entries, mut truncated) = (Vec::new(), false);
    for (_, name) in names {
        let Ok(Some(meta)) = project.check(&dir.path.join(&name)) else {
            continue;
        };
        if entries.len() == MAX_ENTRIES {
            truncated = true;
            break;
        }
        let (kind, size) = if meta.is_dir() {
            (FileKind::Directory, None)
        } else {
            (FileKind::File, Some(meta.len()))
        };
        entries.push(FileEntry { name, kind, size });
    }
    Ok(FileListReport {
        path,
        entries,
        truncated,
    })
}

/// `GET /v1/files/content?path=`: one UTF-8 text file and its hash.
pub(super) async fn content(
    State(api): State<Arc<Api>>,
    RawQuery(q): RawQuery,
) -> Result<Json<FileContentReport>, ApiError> {
    let path = path_param(q.as_deref())?;
    let file = api.file.clone();
    blocking(move || read_file(&file, path).map(Json)).await?
}

fn read_file(file: &Path, path: String) -> Result<FileContentReport, ApiError> {
    let rel = RelPath::parse(&path).map_err(|_| invalid_path())?;
    let found = Project::open(file)?.resolve(Some(&rel))?;
    let (content, hash) = read_text(&found)?;
    Ok(FileContentReport {
        path,
        content,
        hash,
    })
}

/// The text of `found` and its hash.
fn read_text(found: &Resolved) -> Result<(String, String), ApiError> {
    let meta = found.meta.as_ref().ok_or_else(not_found)?;
    if !meta.is_file() {
        let msg = "not a file: list it with `/v1/files`";
        return Err(conflict("not_a_file", msg));
    }
    if meta.len() > MAX_FILE {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(&found.path)
        .and_then(|f| f.take(MAX_FILE + 1).read_to_end(&mut bytes))
        .map_err(|_| ApiError::internal("cannot read the file"))?;
    // It may have grown since the size check.
    if bytes.len() as u64 > MAX_FILE {
        return Err(too_large());
    }
    let hash = Digest::hash(&bytes).to_hex();
    let content = String::from_utf8(bytes).map_err(|_| not_text())?;
    Ok((content, hash))
}

/// `409 file_changed` unless `want` is the hash of the file `found`.
fn check_hash(found: &Resolved, want: &str) -> Result<(), ApiError> {
    if read_text(found)?.1 != want {
        return Err(conflict(
            "file_changed",
            "the file changed: reload it and retry",
        ));
    }
    Ok(())
}

/// `PUT /v1/files/content?path=`: with `If-None-Match: *` creates the file, of any bytes and
/// size, and its folders (`201`); with `If-Match: <hash>` replaces it with UTF-8 text up to 1 MiB
/// (`200`).
pub(super) async fn write(
    State(api): State<Arc<Api>>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
    body: Body,
) -> Result<(StatusCode, Json<FileWriteReport>), ApiError> {
    let if_match = header_value(&headers, header::IF_MATCH);
    let if_none_match = header_value(&headers, header::IF_NONE_MATCH);
    let creating = if_match.is_none() && if_none_match.as_deref() == Some("*");
    // Only a creation is unlimited.
    if !creating && declares_too_much(&headers) {
        return Err(payload_too_large());
    }
    let path = path_param(q.as_deref())?;
    let rel = RelPath::parse(&path).map_err(|_| invalid_path())?;
    // `None`: create.
    let want = match (if_match, if_none_match) {
        (Some(hash), None) => Some(hash),
        _ if creating => None,
        _ => {
            return Err(if_match_required(
                "send either `If-Match: <hash>` to replace a file or `If-None-Match: *` to create it",
            ));
        }
    };
    let body = body.into_data_stream();
    let file = api.file.clone();
    let (status, hash) = if let Some(want) = want {
        let bytes = read_small(body, UPLOAD_IDLE, &api.stopping).await?;
        if std::str::from_utf8(&bytes).is_err() {
            return Err(not_text());
        }
        // The guard moves into the blocking task: a dropped request cannot release it mid-write.
        let guard = Arc::clone(&api.write_lock).lock_owned().await;
        let hash = Digest::hash(&bytes).to_hex();
        blocking(move || {
            let _guard = guard;
            replace_file(&file, &rel, &want, &bytes)
        })
        .await??;
        (StatusCode::OK, hash)
    } else {
        // Without the lock and before the body: only to avoid a useless transfer.
        let (f, r) = (file.clone(), rel.clone());
        let dir = blocking(move || check_new(&f, &r)).await??.1;
        // In the blocking pool: it writes, and the body errors when the client goes away.
        let stopping = api.stopping.clone();
        let (tmp, hash) =
            blocking_async(async move { receive(&dir, body, UPLOAD_IDLE, &stopping).await })
                .await?;
        // Not held while waiting for the client.
        let guard = Arc::clone(&api.write_lock).lock_owned().await;
        blocking(move || {
            let _guard = guard;
            publish(&file, &rel, tmp)
        })
        .await??;
        (StatusCode::CREATED, hash.to_hex())
    };
    Ok((status, Json(FileWriteReport { path, hash })))
}

/// The next chunk of the body, `None` at its end: `408` after `idle` without one, `400` if it is
/// cut short, `503` if the server is stopping (which also comes before a silently dropped
/// connection could look like the end of the body).
async fn next_chunk<E>(
    body: &mut (impl Stream<Item = Result<Bytes, E>> + Unpin),
    idle: Duration,
    stopping: &CancelToken,
) -> Result<Option<Bytes>, ApiError> {
    tokio::select! {
        biased;
        () = stopping.cancelled() => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "shutting_down",
            "the server is stopping",
        )),
        next = tokio::time::timeout(idle, body.next()) => match next {
            Err(_) => Err(ApiError::new(
                StatusCode::REQUEST_TIMEOUT,
                "upload_timeout",
                format!("no data for {} s", idle.as_secs()),
            )),
            Ok(chunk) => chunk.transpose().map_err(|_| {
                ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "upload_incomplete",
                    "the body ended before its end",
                )
            }),
        },
    }
}

/// The whole body of a replacement, at most [`MAX_FILE`] bytes.
async fn read_small<E>(
    mut body: impl Stream<Item = Result<Bytes, E>> + Unpin,
    idle: Duration,
    stopping: &CancelToken,
) -> Result<Vec<u8>, ApiError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = next_chunk(&mut body, idle, stopping).await? {
        if (bytes.len() + chunk.len()) as u64 > MAX_FILE {
            return Err(payload_too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Writes the body to a synced temporary file in `dir`, chunk by chunk: the file and its hash.
async fn receive<E>(
    dir: &Path,
    mut body: impl Stream<Item = Result<Bytes, E>> + Unpin,
    idle: Duration,
    stopping: &CancelToken,
) -> Result<(TempFile, Digest), ApiError> {
    let mut tmp = TempFile::create_in(dir).map_err(|e| write_error(&e))?;
    let mut hasher = Hasher::new();
    while let Some(chunk) = next_chunk(&mut body, idle, stopping).await? {
        hasher.update(&chunk);
        tmp.file.write_all(&chunk).map_err(|e| write_error(&e))?;
    }
    tmp.file.sync_all().map_err(|e| write_error(&e))?;
    Ok((tmp, hasher.finalize()))
}

/// `507 insufficient_storage` for a full disk or quota, otherwise `500`; never with a path.
fn write_error(e: &std::io::Error) -> ApiError {
    use std::io::ErrorKind::{QuotaExceeded, StorageFull};
    if matches!(e.kind(), StorageFull | QuotaExceeded) {
        let msg = "no space left to write the file";
        ApiError::new(
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_storage",
            msg,
        )
    } else {
        ApiError::internal("cannot write the file")
    }
}

/// Replaces `rel` if it has the hash `want`.
fn replace_file(file: &Path, rel: &RelPath, want: &str, bytes: &[u8]) -> Result<(), ApiError> {
    let project = Project::open(file)?;
    let target = project.resolve(Some(rel))?;
    project.refuse_pipeline(&target)?;
    check_hash(&target, want)?;
    write_atomic(&target.path, bytes).map_err(|e| write_error(&e))
}

/// Whether `rel` can be created: the project and the deepest folder of `rel` that exists (checked
/// by `resolve`, and on the same file system as the file to be).
fn check_new(file: &Path, rel: &RelPath) -> Result<(Project, PathBuf), ApiError> {
    let project = Project::open(file)?;
    let target = project.resolve(Some(rel))?;
    project.refuse_pipeline(&target)?;
    if target.meta.is_some() {
        return Err(file_exists());
    }
    Ok((project, target.dir))
}

/// Gives the received file its name `rel`, unless something took it meanwhile.
fn publish(file: &Path, rel: &RelPath, tmp: TempFile) -> Result<(), ApiError> {
    let project = check_new(file, rel)?.0;
    let mut made = Vec::new();
    let res = create(file, &project.root, rel, &mut made)
        .and_then(|p| tmp.persist(&p).map_err(|e| write_error(&e)));
    if res.is_err() {
        // Exactly what this request created, the last first; never a recursive delete.
        for (path, is_dir) in made.iter().rev() {
            let _ = if *is_dir {
                std::fs::remove_dir(path)
            } else {
                std::fs::remove_file(path)
            };
        }
    }
    res
}

/// Creates the missing folders of `rel` and then `rel` itself, empty, one at a time, adding each
/// to `made`. An excluded path that does not exist yet may be reached under another spelling (the
/// file system decides which names are the same), and only shows once created: so after each
/// creation the exclusions are read again and the target checked again.
fn create(
    file: &Path,
    root: &Path,
    rel: &RelPath,
    made: &mut Vec<(PathBuf, bool)>,
) -> Result<PathBuf, ApiError> {
    let mut path = root.to_path_buf();
    let mut names = rel.as_str().split('/').peekable();
    while let Some(name) = names.next() {
        path.push(name);
        let is_dir = names.peek().is_some();
        let new = if is_dir {
            std::fs::create_dir(&path)
        } else {
            std::fs::File::create_new(&path).map(drop)
        };
        match new {
            Ok(()) => made.push((path.clone(), is_dir)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !is_dir {
                    return Err(file_exists());
                }
            }
            Err(e) => return Err(write_error(&e)),
        }
        Project::open(file)?.resolve(Some(rel))?;
    }
    Ok(path)
}

/// `DELETE /v1/files/content?path=`: a file with `If-Match: <hash>` (`*`: whatever its content),
/// or an empty folder.
pub(super) async fn remove(
    State(api): State<Arc<Api>>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let path = path_param(q.as_deref())?;
    let rel = RelPath::parse(&path).map_err(|_| invalid_path())?;
    let want = header_value(&headers, header::IF_MATCH);
    let guard = Arc::clone(&api.write_lock).lock_owned().await;
    let file = api.file.clone();
    blocking(move || {
        let _guard = guard;
        remove_path(&file, &rel, want.as_deref())?;
        Ok(StatusCode::NO_CONTENT)
    })
    .await?
}

/// Removes the file `rel` if it has the hash `want` or `want` is `*`, or the empty folder `rel`
/// (`None`).
fn remove_path(file: &Path, rel: &RelPath, want: Option<&str>) -> Result<(), ApiError> {
    let project = Project::open(file)?;
    let target = project.resolve(Some(rel))?;
    project.refuse_pipeline(&target)?;
    let failed = |_| ApiError::internal("cannot delete");
    if target.meta.as_ref().ok_or_else(not_found)?.is_dir() {
        if want.is_some() {
            return Err(conflict(
                "not_a_file",
                "a folder is deleted without `If-Match`",
            ));
        }
        std::fs::remove_dir(&target.path).map_err(|e| match e.kind() {
            std::io::ErrorKind::DirectoryNotEmpty => {
                conflict("directory_not_empty", "the folder is not empty")
            }
            _ => failed(e),
        })
    } else {
        let want = want.ok_or_else(|| {
            if_match_required("`If-Match` is required: the `hash` of the file, or `*`")
        })?;
        // `*` deletes without reading: a binary or large file has no hash.
        if want != "*" {
            check_hash(&target, want)?;
        }
        std::fs::remove_file(&target.path).map_err(failed)
    }
}

fn file_exists() -> ApiError {
    conflict("file_exists", "something is already there")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The checks that must hold on every OS (`tests/api.rs` runs on Unix only).
    #[test]
    fn resolve_stays_out_of_the_excluded_paths() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let yaml = "version: 1\nname: f\nstore: { path: var/cas }\nblocks: {}\n";
        std::fs::write(root.join("mallops.yaml"), yaml).unwrap();
        std::fs::create_dir_all(root.join("var/cas")).unwrap();
        std::fs::create_dir(root.join("long folder name")).unwrap();
        let project = Project::open(&root.join("mallops.yaml")).ok().unwrap();
        let found = |p: &str| {
            project
                .resolve(Some(&RelPath::parse(p).unwrap()))
                .map(|r| r.meta.is_some())
                .map_err(|e| e.status.as_u16())
        };
        assert_eq!(found("mallops.yaml"), Ok(true));
        assert_eq!(found("long folder name"), Ok(true));
        assert_eq!(found("new/dir/file.txt"), Ok(false));
        for p in ["var/cas", "VAR/Cas/new", ".env", "x.PEM", "mallops.yaml/x"] {
            assert_eq!(found(p), Err(404), "{p}");
        }
        #[cfg(windows)]
        {
            let made = std::process::Command::new("cmd")
                .args(["/C", "mklink", "/J"])
                .arg(root.join("junction"))
                .arg(root.join("var"))
                .status()
                .unwrap();
            assert!(made.success());
            assert_eq!(found("junction"), Err(404));
            assert_eq!(found("junction/cas"), Err(404));
            // Short names exist only where the volume generates them.
            if root.join("LONGFO~1").exists() {
                assert_eq!(found("LONGFO~1"), Err(404));
            }
        }
    }

    /// A replacement (`want`) or a creation as `write` does it, the body already in memory.
    fn write_file(
        file: &Path,
        rel: &RelPath,
        want: Option<&str>,
        bytes: &[u8],
    ) -> Result<StatusCode, ApiError> {
        if let Some(want) = want {
            return replace_file(file, rel, want, bytes).map(|()| StatusCode::OK);
        }
        let dir = check_new(file, rel)?.1;
        let mut tmp = TempFile::create_in(&dir).map_err(|e| write_error(&e))?;
        tmp.file.write_all(bytes).map_err(|e| write_error(&e))?;
        publish(file, rel, tmp).map(|()| StatusCode::CREATED)
    }

    /// `receive` of `chunks` (`Err`: the connection broke), then, if `open`, nothing more.
    fn received(
        dir: &Path,
        chunks: &[Result<&'static [u8], ()>],
        open: bool,
        stopping: &CancelToken,
    ) -> Result<(TempFile, Digest), (u16, &'static str)> {
        let chunks: Vec<_> = chunks.iter().map(|c| c.map(Bytes::from_static)).collect();
        let rest = futures_util::stream::unfold((), move |()| async move {
            if open {
                std::future::pending::<()>().await;
            }
            None
        });
        let body = Box::pin(futures_util::stream::iter(chunks).chain(rest));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let idle = Duration::from_millis(20);
        code(rt.block_on(receive(dir, body, idle, stopping)))
    }

    #[test]
    fn a_body_is_written_and_hashed_or_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let count = || std::fs::read_dir(dir.path()).unwrap().count();
        let run = mallops_core::CancelSource::new();
        let stopping = run.token();
        let chunks: &[Result<&[u8], ()>] = &[Ok(b"\xff\0"), Ok(b"two")];
        let (tmp, hash) = received(dir.path(), chunks, false, &stopping).ok().unwrap();
        assert_eq!(hash, Digest::hash(b"\xff\0two"));
        assert_eq!(count(), 1);
        tmp.persist(&dir.path().join("x")).unwrap();
        assert_eq!(std::fs::read(dir.path().join("x")).unwrap(), b"\xff\0two");
        assert_eq!(count(), 1);
        let failed = |chunks, open| received(dir.path(), chunks, open, &stopping).map(drop);
        assert_eq!(failed(chunks, true), Err((408, "upload_timeout")));
        let cut: &[Result<&[u8], ()>] = &[Ok(b"a"), Err(())];
        assert_eq!(failed(cut, false), Err((400, "upload_incomplete")));
        // Also when the body seems to have ended.
        run.cancel();
        assert_eq!(failed(chunks, false), Err((503, "shutting_down")));
        assert_eq!(count(), 1);
    }

    #[test]
    fn a_full_disk_is_507_without_a_path() {
        use std::io::{Error, ErrorKind};
        for (kind, want) in [
            (ErrorKind::StorageFull, (507, "insufficient_storage")),
            (ErrorKind::QuotaExceeded, (507, "insufficient_storage")),
            (ErrorKind::PermissionDenied, (500, "internal")),
        ] {
            let e = write_error(&Error::new(kind, "/secret/path"));
            assert_eq!((e.status.as_u16(), e.code), want);
            assert!(!e.message.contains("secret"), "{}", e.message);
        }
    }

    /// The checks before the body do not count: they are repeated once it is there.
    #[test]
    fn a_name_taken_during_the_upload_is_not_overwritten() {
        let (dir, file) = project("store: { kind: memory }");
        let tmp = TempFile::create_in(dir.path()).unwrap();
        std::fs::create_dir(dir.path().join("a")).unwrap();
        std::fs::write(dir.path().join("a/x"), "theirs").unwrap();
        let got = code(publish(&file, &rel("a/x"), tmp));
        assert_eq!(got, Err((409, "file_exists")));
        assert_eq!(std::fs::read(dir.path().join("a/x")).unwrap(), b"theirs");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    /// Excluded meanwhile: it must look missing, not taken.
    #[test]
    fn a_name_excluded_during_the_upload_looks_missing() {
        let (dir, file) = project("store: { kind: memory }");
        let tmp = TempFile::create_in(dir.path()).unwrap();
        std::fs::write(dir.path().join("x"), "theirs").unwrap();
        let yaml = std::fs::read_to_string(&file).unwrap();
        std::fs::write(&file, yaml.replace("{ kind: memory }", "{ path: x }")).unwrap();
        let got = code(publish(&file, &rel("x"), tmp));
        assert_eq!(got, Err((404, "file_not_found")));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    /// The same file system as the file to be, also when a folder of the project is a mount.
    #[test]
    fn the_temporary_file_goes_in_the_deepest_folder_that_exists() {
        let (dir, file) = project("store: { kind: memory }");
        std::fs::create_dir(dir.path().join("a")).unwrap();
        let root = dir.path().canonicalize().unwrap();
        for (path, want) in [("x", ""), ("n/x", ""), ("a/x", "a"), ("a/b/c/x", "a")] {
            let got = code(check_new(&file, &rel(path)).map(|(_, dir)| dir)).unwrap();
            assert_eq!(got, root.join(want), "{path}");
        }
    }

    #[test]
    fn any_content_is_deleted_with_a_star() {
        let (dir, file) = project("store: { kind: memory }");
        std::fs::write(dir.path().join("bin"), [0xff; 2]).unwrap();
        std::fs::create_dir(dir.path().join("d")).unwrap();
        let got = code(remove_path(&file, &rel("d"), Some("*")));
        assert_eq!(got, Err((409, "not_a_file")));
        assert_eq!(code(remove_path(&file, &rel("bin"), Some("*"))), Ok(()));
        assert!(!dir.path().join("bin").exists());
    }

    /// `(status, code)` of the error of a result.
    fn code<T>(res: Result<T, ApiError>) -> Result<T, (u16, &'static str)> {
        res.map_err(|e| (e.status.as_u16(), e.code))
    }

    /// A project in a temporary folder whose pipeline has `yaml` as `store:` and `lineage:`.
    fn project(yaml: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        let yaml = format!("version: 1\nname: f\n{yaml}\nblocks: {{}}\n");
        std::fs::write(&file, yaml).unwrap();
        (dir, file)
    }

    fn rel(p: &str) -> RelPath {
        RelPath::parse(p).unwrap()
    }

    fn create_at(file: &Path, p: &str) -> Result<StatusCode, (u16, &'static str)> {
        code(write_file(file, &rel(p), None, b"new"))
    }

    const GONE: (u16, &str) = (404, "file_not_found");

    #[test]
    fn configured_paths_with_dots_and_slashes_are_excluded() {
        for (yaml, excluded) in [
            ("store: { path: ./store }", "store/x"),
            ("store: { path: a/../cas }", "cas/x"),
            (
                "store: { kind: memory }\nlineage: [{ sink: sqlite, with: { path: sub/lineage.db } }]",
                "sub/lineage.db",
            ),
            (
                "store: { kind: memory }\nlineage: [{ sink: sqlite, with: { path: sub/lineage.db } }]",
                "sub/lineage.db-wal",
            ),
        ] {
            let (dir, file) = project(yaml);
            // Both while it does not exist and once it does.
            assert_eq!(create_at(&file, excluded), Err(GONE), "{yaml}");
            let path = dir.path().join(excluded);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "secret").unwrap();
            assert_eq!(
                code(read_file(&file, excluded.to_owned())).map(drop),
                Err(GONE)
            );
            let hash = Digest::hash(b"secret").to_hex();
            let got = code(remove_path(&file, &rel(excluded), Some(&hash)));
            assert_eq!(got, Err(GONE), "{yaml}");
        }
    }

    #[test]
    fn an_unknown_lineage_database_serves_nothing() {
        for lineage in [
            "[{ sink: \"${env:UNSET_SINK_272}\", with: { path: a.db } }]",
            "[{ sink: sqlite, with: { path: \"file:a.db\" } }]",
        ] {
            let (_dir, file) = project(&format!("store: {{ kind: memory }}\nlineage: {lineage}"));
            let got = code(read_file(&file, "a.db".to_owned())).map(drop);
            assert_eq!(got, Err((422, "pipeline_invalid")), "{lineage}");
        }
    }

    #[test]
    fn files_are_created_replaced_and_deleted() {
        let (dir, file) = project("store: { path: var/cas }");
        let p = rel("a/b/x.txt");
        assert_eq!(create_at(&file, "a/b/x.txt"), Ok(StatusCode::CREATED));
        assert_eq!(create_at(&file, "a/b/x.txt"), Err((409, "file_exists")));
        let hash = |s: &str| Digest::hash(s.as_bytes()).to_hex();
        let stale = code(write_file(&file, &p, Some(&hash("old")), b"two"));
        assert_eq!(stale.map(drop), Err((409, "file_changed")));
        let done = code(write_file(&file, &p, Some(&hash("new")), b"two"));
        assert_eq!(done, Ok(StatusCode::OK));
        assert_eq!(std::fs::read(dir.path().join("a/b/x.txt")).unwrap(), b"two");
        for (path, want, err) in [
            ("a/b", Some(hash("two")), (409, "not_a_file")),
            ("a", None, (409, "directory_not_empty")),
            ("a/b/x.txt", None, (400, "if_match_required")),
            (
                "mallops.yaml",
                Some(hash("two")),
                (409, "use_pipeline_endpoint"),
            ),
        ] {
            let got = code(remove_path(&file, &rel(path), want.as_deref()));
            assert_eq!(got, Err(err), "{path}");
        }
        assert_eq!(code(remove_path(&file, &p, Some(&hash("two")))), Ok(()));
        for folder in ["a/b", "a"] {
            assert_eq!(code(remove_path(&file, &rel(folder), None)), Ok(()));
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    /// A creation that fails leaves no folder behind.
    #[test]
    fn a_failed_creation_is_undone() {
        let (dir, file) = project("store: { kind: memory }");
        // Too long a name for the file, after its folders were made.
        let path = format!("a/b/{}", "n".repeat(300));
        assert!(create_at(&file, &path).is_err());
        assert!(!dir.path().join("a").exists());
    }

    /// Files and links named like a temporary file are never truncated, nor in the way.
    #[test]
    fn temporary_like_names_are_left_alone() {
        let (dir, file) = project("store: { kind: memory }");
        let root = dir.path();
        let old = format!("x.{}.tmp", std::process::id());
        std::fs::write(root.join(&old), "mine").unwrap();
        std::fs::write(root.join(".mallops-0.tmp"), "orphan").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(root.join(&old), root.join(".mallops-1.tmp")).unwrap();
        assert_eq!(create_at(&file, "x"), Ok(StatusCode::CREATED));
        write_atomic(&file, b"pipeline").unwrap();
        assert_eq!(std::fs::read(root.join(&old)).unwrap(), b"mine");
        assert_eq!(
            std::fs::read(root.join(".mallops-0.tmp")).unwrap(),
            b"orphan"
        );
    }

    /// The names the macOS file system takes for the same are refused, before and after the
    /// excluded path exists.
    #[cfg(target_os = "macos")]
    #[test]
    fn equivalent_spellings_of_excluded_paths_are_refused() {
        // Long s for `s`; NFD for the NFC of the configuration.
        for (store, spelled) in [("var/cas", "var/ca\u{17f}"), ("caf\u{e9}", "cafe\u{301}")] {
            let (dir, file) = project(&format!("store: {{ path: {store} }}"));
            let path = format!("{spelled}/x");
            assert_eq!(create_at(&file, &path), Err(GONE), "{spelled}");
            assert!(!dir.path().join(store).exists(), "{spelled}");
            std::fs::create_dir_all(dir.path().join(store)).unwrap();
            assert_eq!(create_at(&file, &path), Err(GONE), "{spelled}");
            std::fs::write(dir.path().join(store).join("y"), "secret").unwrap();
            let read = code(read_file(&file, format!("{spelled}/y")));
            assert_eq!(read.map(drop), Err(GONE), "{spelled}");
        }
        // The companion of a database that exists.
        let sinks = "lineage: [{ sink: sqlite, with: { path: runs.db } }]";
        let (dir, file) = project(&format!("store: {{ kind: memory }}\n{sinks}"));
        std::fs::write(dir.path().join("runs.db"), "db").unwrap();
        assert_eq!(create_at(&file, "run\u{17f}.db-wal"), Err(GONE));
        assert!(!dir.path().join("runs.db-wal").exists());
    }
}
