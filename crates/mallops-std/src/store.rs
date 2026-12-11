//! Remote [`ArtifactStore`] on any [`object_store::ObjectStore`] (S3, GCS, Azure, in-memory), with the same layout as [`mallops_core::LocalStore`] (ADR-0006, ADR-0007 D3).
//!
//! Under the store prefix:
//! - `artifacts/<artifact-id>/payload/<rel-path>`: payload files, written first;
//! - `artifacts/<artifact-id>/manifest.json`: canonical manifest, written **last**: it is the
//!   commit, and `exists` / `get` look only at it;
//! - `meta/<key>`: mutable metadata.

use std::io::Cursor;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use mallops_core::store::payload::{self, PayloadEntry};
use mallops_core::{
    Artifact, ArtifactId, ArtifactStore, BoxFuture, Error, Manifest, PayloadFile, PayloadSource,
    RelPath, StoreError,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{HeaderValue, ListResult, ObjectStore, ObjectStoreExt};
// Named only to enable `rustls-no-provider` on object_store's HTTP client (see Cargo.toml).
#[cfg(feature = "_store-cloud")]
use reqwest as _;

const MANIFEST: &str = "manifest.json";

/// An [`ArtifactStore`] on an [`ObjectStore`] under a key prefix.
///
/// `put` hashes the payload, then (unless the manifest already exists) uploads every payload file
/// and the manifest last; `fetch` and `verify` download and recompute the [`ArtifactId`], so a
/// tampered object yields [`StoreError::Corrupted`].
///
/// ponytail: one file at a time in memory and single-request uploads (no multipart), so a payload
/// file must fit in memory and in the backend's single-PUT limit (5 GiB on S3); switch to
/// `put_multipart` + streaming when artifacts outgrow that.
pub struct ObjectArtifactStore {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl std::fmt::Debug for ObjectArtifactStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Not derived: a backend's `Debug` may include its credential provider; its `Display`
        // names only the backend and bucket.
        f.debug_struct("ObjectArtifactStore")
            .field("store", &format_args!("{}", self.store))
            .field("prefix", &self.prefix.as_ref())
            .finish()
    }
}

impl ObjectArtifactStore {
    /// A store on `store` under `prefix` (`""` for the root; leading/trailing `/` ignored).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidPath`] if `prefix` has empty, `.` or `..` segments or control characters.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Self, Error> {
        let prefix = Path::parse(prefix).map_err(|e| Error::InvalidPath(e.to_string()))?;
        Ok(Self { store, prefix })
    }

    /// A store from a URL: `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix`
    /// (each behind its `store-s3` / `store-gcs` / `store-azure` feature) or `memory://` (tests).
    /// For a local directory use [`mallops_core::LocalStore`].
    ///
    /// Credentials come only from the environment / provider chain (`AmazonS3Builder::from_env`
    /// and the like), never from the URL.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for a URL with user info (`s3://key:secret@…`), a query or fragment, an
    /// empty (except `memory://`) bucket/container name or one with characters other than
    /// letters, digits, `.`, `-`, `_`, an invalid prefix, an unsupported scheme or a backend that
    /// cannot be built. Messages never echo any part of the URL (it may hold a credential pasted
    /// by mistake).
    pub fn from_url(url: &str) -> Result<Self, Error> {
        // `http(s)://` is a read-only source for `std/ingest.*`, not a store backend.
        if url.starts_with("http://") || url.starts_with("https://") {
            return Err(unsupported_scheme());
        }
        let (store, prefix) = open(url, None, None)?;
        Ok(Self { store, prefix })
    }

    fn key(&self, rest: &str) -> Result<Path, Error> {
        let full = if self.prefix.as_ref().is_empty() {
            rest.to_owned()
        } else {
            format!("{}/{rest}", self.prefix)
        };
        Path::parse(full).map_err(|e| Error::InvalidPath(e.to_string()))
    }

    fn manifest_key(&self, id: &ArtifactId) -> Result<Path, Error> {
        self.key(&format!("artifacts/{id}/{MANIFEST}"))
    }

    async fn read(&self, key: &Path) -> Result<Option<Vec<u8>>, Error> {
        match self.store.get(key).await {
            Ok(got) => Ok(Some(got.bytes().await.map_err(backend)?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(backend(e)),
        }
    }

    async fn head(&self, key: &Path) -> Result<bool, Error> {
        match self.store.head(key).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(backend(e)),
        }
    }

    /// One listing level strictly under `dir` (backends differ on whether `dir` itself shows up).
    async fn children(&self, dir: &Path) -> Result<ListResult, Error> {
        let mut level = match self.store.list_with_delimiter(Some(dir)).await {
            Ok(level) => level,
            Err(object_store::Error::NotFound { .. }) => {
                return Ok(ListResult {
                    common_prefixes: Vec::new(),
                    objects: Vec::new(),
                    extensions: Default::default(),
                });
            }
            Err(e) => return Err(backend(e)),
        };
        level.objects.retain(|o| o.location != *dir);
        Ok(level)
    }

    /// Every object key strictly under `dir`, recursively.
    async fn list(&self, dir: &Path) -> Result<Vec<Path>, Error> {
        let mut out = Vec::new();
        let mut stack = vec![dir.clone()];
        while let Some(dir) = stack.pop() {
            let level = self.children(&dir).await?;
            out.extend(level.objects.into_iter().map(|o| o.location));
            stack.extend(level.common_prefixes);
        }
        Ok(out)
    }

    async fn manifest(&self, id: &ArtifactId) -> Result<Manifest, Error> {
        let bytes = self
            .read(&self.manifest_key(id)?)
            .await?
            .ok_or(StoreError::NotFound(*id))?;
        let manifest: Manifest = serde_json::from_slice(&bytes)
            .map_err(|e| corrupted(id, format!("malformed manifest.json: {e}")))?;
        payload::check_schema(&manifest).map_err(|e| corrupted(id, e.to_string()))?;
        Ok(manifest)
    }

    /// The stored payload files of `id` as `(relative path, object key)`.
    async fn payload_keys(&self, id: &ArtifactId) -> Result<Vec<(RelPath, Path)>, Error> {
        let dir = self.key(&format!("artifacts/{id}/payload"))?;
        self.list(&dir)
            .await?
            .into_iter()
            .map(|key| {
                let rel = relative(&dir, &key)
                    .ok_or_else(|| corrupted(id, format!("unexpected payload key `{key}`")))?;
                Ok((rel, key))
            })
            .collect()
    }

    async fn download(&self, id: &ArtifactId, rel: &RelPath, key: &Path) -> Result<Vec<u8>, Error> {
        self.read(key)
            .await?
            .ok_or_else(|| corrupted(id, format!("payload file `{rel}` vanished")))
    }
}

/// Opens the backend of `url` (`memory://`, `s3://`, `gs://`, `az://`, and with `ingest-remote`
/// `http(s)://host[:port]/key`) and returns it with the key / prefix part of the URL.
///
/// `auth` is sent as the `Authorization` header (HTTP(S) only); `timeout_secs` sets the
/// per-request timeout of the backend client (default 30 s covers the whole body, too short for
/// large downloads). Validation is shared by [`ObjectArtifactStore::from_url`] and the ingest
/// blocks; messages never echo any part of the URL.
pub(crate) fn open(
    url: &str,
    auth: Option<HeaderValue>,
    timeout_secs: Option<u64>,
) -> Result<(Arc<dyn ObjectStore>, Path), Error> {
    let err = |msg: &str| Error::Config(format!("invalid store URL: {msg}"));
    // Before any split: a secret key may itself contain `/`.
    if url.contains('@') {
        return Err(err(
            "it must not contain credentials (user or password): they come from the \
             environment / provider chain",
        ));
    }
    if url.contains(['?', '#']) {
        return Err(err("it must not have a query or fragment"));
    }
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| err("it needs a scheme (e.g. `s3://`)"))?;
    let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
    #[cfg(not(feature = "ingest-remote"))]
    let _ = (&auth, &timeout_secs);
    #[cfg(feature = "ingest-remote")]
    let timeout = timeout_secs.map(|s| format!("{s}s"));
    #[cfg(feature = "ingest-remote")]
    if matches!(scheme, "http" | "https") {
        // host[:port] or [v6]:port; the key is percent-decoded like a URL path.
        let valid =
            |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':' | '[' | ']');
        if bucket.is_empty() || !bucket.chars().all(valid) {
            return Err(err(
                "the host must be non-empty (letters, digits, `.`, `-`, `_`, `:`)",
            ));
        }
        let key = Path::from_url_path(path)
            .map_err(|_| err("the path has empty, `.` or `..` segments or invalid characters"))?;
        install_tls();
        let mut options = object_store::ClientOptions::new().with_allow_http(scheme == "http");
        if let Some(mut v) = auth {
            v.set_sensitive(true);
            let mut h = object_store::HeaderMap::new();
            h.insert("authorization", v);
            options = options.with_default_headers(h);
        }
        let mut b = object_store::http::HttpBuilder::new()
            .with_url(format!("{scheme}://{bucket}"))
            .with_client_options(options)
            // A total timeout wraps the download; the default 10 retries over 3 min would outlive it.
            .with_retry(object_store::RetryConfig {
                max_retries: 2,
                retry_timeout: std::time::Duration::from_secs(30),
                ..Default::default()
            });
        if let Some(t) = timeout {
            b = b.with_config(object_store::ClientConfigKey::Timeout, t);
        }
        let store = b.build().map_err(|_| err("cannot build the HTTP client"))?;
        return Ok((Arc::new(store), key));
    }
    let valid = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
    if (bucket.is_empty() && scheme != "memory") || !bucket.chars().all(valid) {
        return Err(err(
            "the bucket/container name must be non-empty and contain only letters, digits, \
             `.`, `-` and `_`",
        ));
    }
    // object_store errors (`Path::parse`, builders) echo their input: never forwarded.
    let prefix = Path::parse(path)
        .map_err(|_| err("the prefix has empty, `.` or `..` segments or invalid characters"))?;
    #[cfg(feature = "_store-cloud")]
    install_tls();
    let store: Arc<dyn ObjectStore> = match scheme {
        "memory" => Arc::new(InMemory::new()),
        #[cfg(feature = "store-s3")]
        "s3" => {
            #[cfg_attr(not(feature = "ingest-remote"), allow(unused_mut))]
            let mut b = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
            #[cfg(feature = "ingest-remote")]
            if let Some(t) = timeout {
                b = b.with_config(
                    object_store::aws::AmazonS3ConfigKey::Client(
                        object_store::ClientConfigKey::Timeout,
                    ),
                    t,
                );
            }
            Arc::new(b.build().map_err(|_| cloud_config())?)
        }
        #[cfg(feature = "store-gcs")]
        "gs" => {
            #[cfg_attr(not(feature = "ingest-remote"), allow(unused_mut))]
            let mut b =
                object_store::gcp::GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket);
            #[cfg(feature = "ingest-remote")]
            if let Some(t) = timeout {
                b = b.with_config(
                    object_store::gcp::GoogleConfigKey::Client(
                        object_store::ClientConfigKey::Timeout,
                    ),
                    t,
                );
            }
            Arc::new(b.build().map_err(|_| cloud_config())?)
        }
        #[cfg(feature = "store-azure")]
        "az" => {
            #[cfg_attr(not(feature = "ingest-remote"), allow(unused_mut))]
            let mut b =
                object_store::azure::MicrosoftAzureBuilder::from_env().with_container_name(bucket);
            #[cfg(feature = "ingest-remote")]
            if let Some(t) = timeout {
                b = b.with_config(
                    object_store::azure::AzureConfigKey::Client(
                        object_store::ClientConfigKey::Timeout,
                    ),
                    t,
                );
            }
            Arc::new(b.build().map_err(|_| cloud_config())?)
        }
        _ => return Err(unsupported_scheme()),
    };
    Ok((store, prefix))
}

fn unsupported_scheme() -> Error {
    Error::Config(
        "invalid store URL: unsupported scheme: use memory://, or s3:// gs:// az:// with the \
         store-s3 / store-gcs / store-azure feature"
            .to_owned(),
    )
}

#[cfg(feature = "_store-cloud")]
fn install_tls() {
    // Fails only when a process-wide provider is already installed, which is then used as is.
    // ponytail: rustls deprecates the ring provider (no post-quantum key exchange); ring is the
    // chosen provider (no aws-lc / C toolchain), move to aws-lc-rs if PQ TLS becomes a requirement.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[cfg(any(feature = "store-s3", feature = "store-gcs", feature = "store-azure"))]
fn cloud_config() -> Error {
    Error::Config(
        "cannot open object store: check the backend's credential, region and account variables \
         in the environment"
            .to_owned(),
    )
}

fn backend(e: object_store::Error) -> Error {
    StoreError::Backend(e.to_string()).into()
}

fn corrupted(id: &ArtifactId, reason: String) -> Error {
    StoreError::Corrupted { id: *id, reason }.into()
}

/// `key` relative to `dir` as a [`RelPath`], if it is strictly under `dir`.
fn relative(dir: &Path, key: &Path) -> Option<RelPath> {
    let rest = key.as_ref().strip_prefix(dir.as_ref())?.strip_prefix('/')?;
    RelPath::parse(rest).ok()
}

/// `Corrupted` unless `manifest` + `files` hash to `id`.
fn check_id(id: &ArtifactId, manifest: &Manifest, files: &[PayloadFile]) -> Result<(), Error> {
    match ArtifactId::compute(manifest, files) {
        Ok(actual) if actual == *id => Ok(()),
        Ok(actual) => Err(corrupted(id, format!("recomputed id {actual} differs"))),
        Err(e) => Err(corrupted(id, e.to_string())),
    }
}

impl ArtifactStore for ObjectArtifactStore {
    fn put<'a>(
        &'a self,
        manifest: Manifest,
        payload: PayloadSource<'a>,
    ) -> BoxFuture<'a, Result<ArtifactId, Error>> {
        Box::pin(async move {
            payload::check_schema(&manifest)?;
            let entries = payload::collect_async(payload).await?;
            // Pass 1: hash, one file in memory at a time (in-memory slices are not copied).
            let mut files = Vec::with_capacity(entries.len());
            for (rel, entry) in &entries {
                files.push(match entry {
                    PayloadEntry::Bytes(bytes) => PayloadFile::from_bytes(rel.clone(), bytes),
                    file => PayloadFile::from_bytes(rel.clone(), &file.read().await?),
                });
            }
            let id = ArtifactId::compute(&manifest, &files)?;
            let manifest_key = self.manifest_key(&id)?;
            if self.head(&manifest_key).await? {
                return Ok(id);
            }
            // Pass 2: upload (re-read, must match pass 1), then the manifest as the commit.
            // ponytail: local files are read twice; avoids a staging prefix + server-side copy.
            for ((rel, entry), expected) in entries.iter().zip(&files) {
                let bytes = entry.read().await?;
                if PayloadFile::from_bytes(rel.clone(), &bytes) != *expected {
                    return Err(StoreError::InvalidPayload(format!(
                        "payload file `{rel}` changed during put"
                    ))
                    .into());
                }
                let key = self.key(&format!("artifacts/{id}/payload/{rel}"))?;
                self.store.put(&key, bytes.into()).await.map_err(backend)?;
            }
            self.store
                .put(&manifest_key, manifest.canonical_json().into())
                .await
                .map_err(backend)?;
            Ok(id)
        })
    }

    fn get<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<Option<Artifact>, Error>> {
        Box::pin(async move {
            match self.manifest(id).await {
                Ok(manifest) => Ok(Some(Artifact::new(*id, manifest))),
                Err(Error::Store(StoreError::NotFound(_))) => Ok(None),
                Err(e) => Err(e),
            }
        })
    }

    fn fetch<'a>(
        &'a self,
        id: &'a ArtifactId,
        dest: &'a FsPath,
    ) -> BoxFuture<'a, Result<PathBuf, Error>> {
        Box::pin(async move {
            let manifest = self.manifest(id).await?;
            let keys = self.payload_keys(id).await?;
            // Downloads stream one file at a time to a blocking writer with the `fetch` checks
            // on `dest`; the id is checked once everything is written.
            // ponytail: on Corrupted, `dest` keeps the bad files (as on any fetch error).
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let out = dest.to_path_buf();
            let writer = tokio::task::spawn_blocking(move || {
                payload::materialize(&out, std::iter::from_fn(|| rx.blocking_recv()))
            });
            let mut files = Vec::with_capacity(keys.len());
            for (rel, key) in keys {
                let item = self.download(id, &rel, &key).await.map(|bytes| {
                    files.push(PayloadFile::from_bytes(rel.clone(), &bytes));
                    (rel, Cursor::new(bytes))
                });
                let failed = item.is_err();
                // A closed channel means the writer stopped with an error, returned below.
                if tx.send(item).await.is_err() || failed {
                    break;
                }
            }
            drop(tx);
            writer
                .await
                .map_err(|e| StoreError::Backend(e.to_string()))??;
            check_id(id, &manifest, &files)?;
            Ok(dest.to_path_buf())
        })
    }

    fn verify<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let manifest = self.manifest(id).await?;
            let mut files = Vec::new();
            for (rel, key) in self.payload_keys(id).await? {
                let bytes = self.download(id, &rel, &key).await?;
                files.push(PayloadFile::from_bytes(rel, &bytes));
            }
            check_id(id, &manifest, &files)
        })
    }

    fn exists<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<bool, Error>> {
        Box::pin(async move { self.head(&self.manifest_key(id)?).await })
    }

    fn put_meta<'a>(
        &'a self,
        key: &'a RelPath,
        data: &'a [u8],
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let conflict = || {
                Error::InvalidPath(format!(
                    "metadata key '{key}' conflicts with an existing key prefix"
                ))
            };
            // ponytail: check-then-write, not atomic against a concurrent writer of a conflicting
            // key (no conditional put expresses "no prefix exists"); fine for one runtime per store.
            let mut ancestor = String::from("meta");
            if let Some((parents, _)) = key.as_str().rsplit_once('/') {
                for segment in parents.split('/') {
                    ancestor = format!("{ancestor}/{segment}");
                    if self.head(&self.key(&ancestor)?).await? {
                        return Err(conflict());
                    }
                }
            }
            let target = self.key(&format!("meta/{key}"))?;
            let below = self.children(&target).await?;
            if !below.objects.is_empty() || !below.common_prefixes.is_empty() {
                return Err(conflict());
            }
            self.store
                .put(&target, data.to_vec().into())
                .await
                .map_err(backend)?;
            Ok(())
        })
    }

    fn get_meta<'a>(&'a self, key: &'a RelPath) -> BoxFuture<'a, Result<Option<Vec<u8>>, Error>> {
        Box::pin(async move { self.read(&self.key(&format!("meta/{key}"))?).await })
    }

    fn list_meta<'a>(&'a self, prefix: &'a RelPath) -> BoxFuture<'a, Result<Vec<RelPath>, Error>> {
        Box::pin(async move {
            let root = self.key("meta")?;
            let base = self.key(&format!("meta/{prefix}"))?;
            let mut keys = Vec::new();
            if self.head(&base).await? {
                keys.push(prefix.clone());
            }
            for key in self.list(&base).await? {
                keys.push(relative(&root, &key).ok_or_else(|| {
                    Error::from(StoreError::Backend(format!(
                        "unexpected metadata key `{key}`"
                    )))
                })?);
            }
            keys.sort();
            Ok(keys)
        })
    }

    fn delete_meta<'a>(&'a self, key: &'a RelPath) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            match self.store.delete(&self.key(&format!("meta/{key}"))?).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(backend(e)),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use mallops_core::store::conformance::check_store;
    use mallops_core::{ArtifactKind, Manifest};

    use super::*;

    #[tokio::test]
    async fn conformance_in_memory() {
        check_store(|| {
            let store = ObjectArtifactStore::new(Arc::new(InMemory::new()), "some/prefix");
            (store.unwrap(), ())
        })
        .await;
        check_store(|| (ObjectArtifactStore::from_url("memory://").unwrap(), ())).await;
    }

    #[tokio::test]
    async fn tampered_payload_is_corrupted() {
        let inner = Arc::new(InMemory::new());
        let store = ObjectArtifactStore::new(Arc::clone(&inner) as _, "p").unwrap();
        let manifest = Manifest::new(ArtifactKind::Blob, "bin");
        let id = store
            .put(manifest, PayloadSource::Bytes(b"payload"))
            .await
            .unwrap();
        store.verify(&id).await.unwrap();

        let key = Path::from(format!("p/artifacts/{id}/payload/data"));
        inner.put(&key, b"evil".to_vec().into()).await.unwrap();

        let err = store.verify(&id).await.unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::Corrupted { .. })),
            "{err:?}"
        );
        let dest = tempfile::tempdir().unwrap();
        let err = store
            .fetch(&id, &dest.path().join("out"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::Corrupted { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn bad_url_is_rejected_without_echo() {
        // (URL, fragments that must not appear in the error)
        for (url, secrets) in [
            (
                // An AWS secret key commonly contains `/`.
                "s3://AKIAEXAMPLE:wJal/K7MD/bPx@bucket/p",
                &["AKIAEXAMPLE", "wJal", "K7MD", "bPx"][..],
            ),
            ("s3://AKIAEXAMPLE@bucket", &["AKIAEXAMPLE"]),
            ("s3://mybkt:hunter2/p", &["mybkt", "hunter2"]),
            ("memory://usr9:hunter2@x/", &["usr9", "hunter2"]),
            (
                "az://container/prefix?sig=hunter2",
                &["container", "hunter2"],
            ),
            ("s3+hunter2://bkt/p", &["hunter2", "bkt"]),
            ("hunter2", &["hunter2"]),
            ("memory://bkt/a/../hunter2", &["bkt", "hunter2"]),
            ("memory://bkt/a//hunter2", &["bkt", "hunter2"]),
            ("ftp://host/x", &[]),
            ("file:///tmp/x", &[]),
            ("s3://", &[]),
        ] {
            let err = ObjectArtifactStore::from_url(url).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{url}: {err:?}");
            let msg = format!("{err} {err:?}");
            assert_eq!(
                msg.contains("credentials"),
                url.contains('@'),
                "{url}: {msg}"
            );
            for secret in secrets {
                assert!(!msg.contains(secret), "{url}: {msg}");
            }
        }
    }

    async fn etag(store: &InMemory, key: &str) -> u64 {
        let tag = store.head(&Path::from(key)).await.unwrap().e_tag.unwrap();
        tag.trim_matches('"').parse().unwrap()
    }

    #[tokio::test]
    async fn manifest_is_written_last_and_existing_artifact_is_not_reuploaded() {
        // `InMemory` numbers its puts: the e-tag of an object is the order it was written in.
        let inner = Arc::new(InMemory::new());
        let store = ObjectArtifactStore::new(Arc::clone(&inner) as _, "p").unwrap();
        let put = || {
            store.put(
                Manifest::new(ArtifactKind::Blob, "bin"),
                PayloadSource::Files(
                    [("a.bin", &b"aaa"[..]), ("sub/b.bin", b"bbb")]
                        .into_iter()
                        .map(|(p, b)| (RelPath::parse(p).unwrap(), b))
                        .collect(),
                ),
            )
        };
        let id = put().await.unwrap();
        let manifest = etag(&inner, &format!("p/artifacts/{id}/manifest.json")).await;
        for rel in ["a.bin", "sub/b.bin"] {
            let file = etag(&inner, &format!("p/artifacts/{id}/payload/{rel}")).await;
            assert!(file < manifest, "{rel} written after the manifest");
        }

        assert_eq!(put().await.unwrap(), id);
        inner
            .put(&Path::from("probe"), b"x".to_vec().into())
            .await
            .unwrap();
        assert_eq!(
            etag(&inner, "probe").await,
            manifest + 1,
            "the second put of an existing artifact uploaded again"
        );
    }

    #[derive(Debug)]
    struct FaultyStore {
        inner: Arc<InMemory>,
        rewrite_on_head: Option<PathBuf>,
        fail_put_suffix: Option<&'static str>,
    }

    impl std::fmt::Display for FaultyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FaultyStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FaultyStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if let Some(suffix) = self.fail_put_suffix
                && location.as_ref().ends_with(suffix)
            {
                return Err(object_store::Error::Generic {
                    store: "FaultyStore",
                    source: "injected put failure".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            // The manifest `head` is the only backend call between pass 1 (hash) and pass 2 (upload).
            if options.head
                && let Some(path) = &self.rewrite_on_head
            {
                std::fs::write(path, b"BBB").unwrap();
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A put that fails after uploading part of the payload leaves no artifact behind; covers both
    /// a file changed between pass 1 and pass 2 and a backend upload error mid-way.
    #[tokio::test]
    async fn interrupted_put_leaves_no_artifact() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a.bin"), b"aaa").unwrap();
        std::fs::write(src.join("b.bin"), b"bbb").unwrap();
        let manifest = Manifest::new(ArtifactKind::Blob, "bin");
        let id = ArtifactId::compute(
            &manifest,
            &[
                PayloadFile::from_bytes(RelPath::parse("a.bin").unwrap(), b"aaa"),
                PayloadFile::from_bytes(RelPath::parse("b.bin").unwrap(), b"bbb"),
            ],
        )
        .unwrap();

        let assert_uncommitted = async |inner: Arc<InMemory>| {
            inner
                .head(&Path::from(format!("p/artifacts/{id}/payload/a.bin")))
                .await
                .unwrap();
            assert!(matches!(
                inner
                    .head(&Path::from(format!("p/artifacts/{id}/manifest.json")))
                    .await,
                Err(object_store::Error::NotFound { .. })
            ));
            let store = ObjectArtifactStore::new(inner, "p").unwrap();
            assert!(!store.exists(&id).await.unwrap());
            assert!(store.get(&id).await.unwrap().is_none());
        };

        // 1. `b.bin` changes on disk between pass 1 (hash) and pass 2 (upload).
        let inner = Arc::new(InMemory::new());
        let faulty = FaultyStore {
            inner: Arc::clone(&inner),
            rewrite_on_head: Some(src.join("b.bin")),
            fail_put_suffix: None,
        };
        let store = ObjectArtifactStore::new(Arc::new(faulty), "p").unwrap();
        let err = store
            .put(manifest.clone(), PayloadSource::Dir(&src))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("changed during put"), "{err:?}");
        assert_uncommitted(inner).await;

        // 2. Backend upload fails on `b.bin` after `a.bin` was uploaded.
        let inner = Arc::new(InMemory::new());
        let faulty = FaultyStore {
            inner: Arc::clone(&inner),
            rewrite_on_head: None,
            fail_put_suffix: Some("/b.bin"),
        };
        let store = ObjectArtifactStore::new(Arc::new(faulty), "p").unwrap();
        let err = store
            .put(
                manifest,
                PayloadSource::Files(
                    [("a.bin", &b"aaa"[..]), ("b.bin", b"bbb")]
                        .into_iter()
                        .map(|(p, b)| (RelPath::parse(p).unwrap(), b))
                        .collect(),
                ),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::Backend(_))),
            "{err:?}"
        );
        assert_uncommitted(inner).await;
    }

    #[tokio::test]
    async fn get_rejects_unsupported_schema_version() {
        let inner = Arc::new(InMemory::new());
        let store = ObjectArtifactStore::new(Arc::clone(&inner) as _, "").unwrap();
        let id = store
            .put(
                Manifest::new(ArtifactKind::Blob, "bin"),
                PayloadSource::Bytes(b"x"),
            )
            .await
            .unwrap();
        let key = Path::from(format!("artifacts/{id}/manifest.json"));
        let raw = inner.get(&key).await.unwrap().bytes().await.unwrap();
        let mut json: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        json["schema_version"] = 999.into();
        inner
            .put(&key, json.to_string().into_bytes().into())
            .await
            .unwrap();
        let err = store.get(&id).await.unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::Corrupted { .. })),
            "{err:?}"
        );
    }

    /// AC #4 of #108: a secret used by a block reaches no stored object (cache entries and
    /// `runs/<id>/lineage.json` under `meta/` included), as `lineage_leak.rs` checks for `LocalStore`.
    #[tokio::test]
    async fn secret_absent_from_every_object_after_a_run() {
        use mallops_core::{
            Block, BlockOutcome, BlockRegistry, BlockSpec, Context, Digest, DraftPayload, Inputs,
            JsonSink, MemorySecretProvider, OutputDraft, OutputDrafts, PipelineBuilder, Port,
            Runtime, RuntimeConfig, Stage,
        };

        const SECRET: &str = "s3cr3t-T0KEN-4f9a1c";

        struct Auth(BlockSpec);
        impl Block for Auth {
            fn spec(&self) -> &BlockSpec {
                &self.0
            }
            fn run<'a>(
                &'a self,
                ctx: &'a Context,
                _: Inputs,
            ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
                Box::pin(async move {
                    let token = ctx.secret("TOKEN")?;
                    assert_eq!(token.expose(), SECRET);
                    let proof = Digest::hash(token.expose().as_bytes());
                    let draft = OutputDraft::new(
                        Manifest::new(ArtifactKind::Blob, "text"),
                        DraftPayload::Bytes(format!("authorized {proof}").into_bytes()),
                    );
                    Ok(BlockOutcome::Produced(
                        OutputDrafts::new().with("out", draft),
                    ))
                })
            }
        }

        let mut reg = BlockRegistry::new();
        let spec = BlockSpec::new("t/auth", "1", Stage::Custom)
            .with_output(Port::new("out", ArtifactKind::Blob));
        reg.register(Arc::new(Auth(spec))).unwrap();
        let mut builder = PipelineBuilder::new("anti-leak");
        builder
            .block("auth", "t/auth".parse().unwrap())
            .with(serde_json::json!({ "token": "${secret:TOKEN}" }));
        let pipeline = builder.build(&reg).unwrap();

        let inner = Arc::new(InMemory::new());
        let store: Arc<dyn ArtifactStore> =
            Arc::new(ObjectArtifactStore::new(Arc::clone(&inner) as _, "p").unwrap());
        let work = tempfile::tempdir().unwrap();
        let mut cfg = RuntimeConfig::new(Arc::clone(&store));
        cfg.lineage = vec![Arc::new(JsonSink::new(Arc::clone(&store)))];
        cfg.secret_provider =
            Arc::new(MemorySecretProvider::default().with_secret("TOKEN", SECRET));
        cfg.workdir_root = work.path().to_path_buf();
        let summary = Runtime::new(cfg).run(&pipeline).await.unwrap();
        assert!(summary.is_success(), "{:?}", summary.nodes);

        let all = ObjectArtifactStore::new(Arc::clone(&inner) as _, "").unwrap();
        let keys = all.list(&Path::from("p")).await.unwrap();
        let lineage = format!("p/meta/runs/{}/lineage.json", summary.run_id);
        assert!(keys.iter().any(|k| k.as_ref() == lineage), "{keys:?}");
        assert!(
            keys.iter().any(|k| k.as_ref().starts_with("p/meta/cache/")),
            "{keys:?}"
        );
        for key in &keys {
            let bytes = inner.get(key).await.unwrap().bytes().await.unwrap();
            assert!(
                !bytes.windows(SECRET.len()).any(|w| w == SECRET.as_bytes()),
                "secret in {key}"
            );
        }
    }
}
