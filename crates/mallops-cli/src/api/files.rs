//! `/v1/files` and `/v1/files/content` (ADR-0022, issue #272): the files of the project, the
//! folder of the pipeline file. [`Project::resolve`] is the only way from a client path to a
//! real one; excluded files and links are answered like missing ones.

use std::fs::Metadata;
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode, header};
use mallops_core::config::LineageConfig;
use mallops_core::{Digest, RelPath};

use super::{Api, ApiError, blocking, header_value, load_config, percent_decode, write_atomic};
use crate::run::{StoreKind, base_dir, parse_sqlite_path, parse_store_kind};

/// Largest file whose content is returned.
const MAX_FILE: u64 = 1 << 20;

/// Most entries of one listing.
const MAX_ENTRIES: usize = 10_000;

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
    #[cfg(unix)]
    ids: Vec<(u64, u64)>,
    /// The pipeline file, and its target if it is a link, case folded.
    pipeline: [PathBuf; 2],
    #[cfg(unix)]
    pipeline_id: Option<(u64, u64)>,
}

/// A client path that passed every check.
struct Resolved {
    /// Real path, which may not exist yet.
    path: PathBuf,
    /// `None` if nothing is there.
    meta: Option<Metadata>,
}

impl Project {
    /// `422 pipeline_invalid` when the store or the lineage database cannot be known.
    fn open(file: &Path) -> Result<Self, ApiError> {
        let cfg = load_config(file, true).map_err(|mut e| {
            // The message of `load_config` carries the path of the file.
            e.message = "the pipeline file is missing or cannot be read".to_owned();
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
            #[cfg(unix)]
            pipeline_id: file.metadata().ok().and_then(|m| id(&m)),
            #[cfg(unix)]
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
        #[cfg(unix)]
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
        let mut meta = self.check(&path)?;
        for name in rel.into_iter().flat_map(|r| r.as_str().split('/')) {
            if hidden(name) || meta.as_ref().is_some_and(|m| !m.is_dir()) {
                return Err(not_found());
            }
            path.push(name);
            meta = self.check(&path)?;
        }
        Ok(Resolved { path, meta })
    }

    /// `409 use_pipeline_endpoint` for the pipeline file, whatever the name it is reached with.
    fn refuse_pipeline(&self, target: &Resolved) -> Result<(), ApiError> {
        let same = self.pipeline.contains(&fold(&target.path));
        #[cfg(unix)]
        let same = same
            || self.pipeline_id.is_some() && target.meta.as_ref().and_then(id) == self.pipeline_id;
        if same {
            let msg = "the pipeline file is written with `PUT /v1/pipeline` and never deleted";
            return Err(conflict("use_pipeline_endpoint", msg));
        }
        Ok(())
    }

    /// Creates the missing folders above `rel` one at a time, each checked after its creation.
    fn create_parents(&self, rel: &RelPath) -> Result<(), ApiError> {
        let Some((parents, _)) = rel.as_str().rsplit_once('/') else {
            return Ok(());
        };
        let mut path = self.root.clone();
        for name in parents.split('/') {
            path.push(name);
            if self.check(&path)?.is_none() {
                match std::fs::create_dir(&path) {
                    Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => {
                        return Err(ApiError::internal("cannot create the folder"));
                    }
                    _ => {}
                }
            }
            if !self.check(&path)?.is_some_and(|m| m.is_dir()) {
                return Err(not_found());
            }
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
    let raw = query
        .unwrap_or_default()
        .split('&')
        .find_map(|kv| kv.strip_prefix("path="))
        .unwrap_or_default();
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
            let is_file = e.file_type().ok()?.is_file();
            let name = e.file_name().into_string().ok()?;
            (!hidden(&name) && RelPath::parse(&name).is_ok()).then_some((is_file, name))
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

fn precondition_required(msg: &str) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "if_match_required", msg)
}

/// `PUT /v1/files/content?path=`: with `If-None-Match: *` creates the file and its folders
/// (`201`), with `If-Match: <hash>` replaces it (`200`), atomically.
pub(super) async fn write(
    State(api): State<Arc<Api>>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<FileWriteReport>), ApiError> {
    let path = path_param(q.as_deref())?;
    let rel = RelPath::parse(&path).map_err(|_| invalid_path())?;
    // `None`: create.
    let want = match (
        header_value(&headers, header::IF_MATCH),
        header_value(&headers, header::IF_NONE_MATCH),
    ) {
        (Some(hash), None) => Some(hash),
        (None, Some(any)) if any == "*" => None,
        _ => {
            return Err(precondition_required(
                "send either `If-Match: <hash>` to replace a file or `If-None-Match: *` to create it",
            ));
        }
    };
    if std::str::from_utf8(&body).is_err() {
        return Err(not_text());
    }
    // The guard moves into the blocking task: a dropped request cannot release it mid-write.
    let guard = Arc::clone(&api.write_lock).lock_owned().await;
    let file = api.file.clone();
    blocking(move || {
        let _guard = guard;
        let project = Project::open(&file)?;
        let target = project.resolve(Some(&rel))?;
        project.refuse_pipeline(&target)?;
        let status = if let Some(want) = want {
            check_hash(&target, &want)?;
            StatusCode::OK
        } else {
            if target.meta.is_some() {
                return Err(conflict("file_exists", "something is already there"));
            }
            project.create_parents(&rel)?;
            StatusCode::CREATED
        };
        write_atomic(&target.path, &body)
            .map_err(|_| ApiError::internal("cannot write the file"))?;
        let hash = Digest::hash(&body).to_hex();
        Ok((status, Json(FileWriteReport { path, hash })))
    })
    .await?
}

/// `DELETE /v1/files/content?path=`: a file with `If-Match: <hash>`, or an empty folder.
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
        let project = Project::open(&file)?;
        let target = project.resolve(Some(&rel))?;
        project.refuse_pipeline(&target)?;
        let failed = |_| ApiError::internal("cannot delete");
        if target.meta.as_ref().ok_or_else(not_found)?.is_dir() {
            std::fs::remove_dir(&target.path).map_err(|e| match e.kind() {
                std::io::ErrorKind::DirectoryNotEmpty => {
                    conflict("directory_not_empty", "the folder is not empty")
                }
                _ => failed(e),
            })?;
        } else {
            let want = want.ok_or_else(|| {
                precondition_required("`If-Match` is required: the `hash` of the file")
            })?;
            check_hash(&target, &want)?;
            std::fs::remove_file(&target.path).map_err(failed)?;
        }
        Ok(StatusCode::NO_CONTENT)
    })
    .await?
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
}
