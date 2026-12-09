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

use mallops_core::store::payload;
use mallops_core::{
    Artifact, ArtifactId, ArtifactStore, BoxFuture, Error, Manifest, PayloadFile, PayloadSource,
    RelPath, StoreError,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ListResult, ObjectStore, ObjectStoreExt};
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
    /// unsupported scheme or a backend that cannot be built. Messages never echo the URL.
    pub fn from_url(url: &str) -> Result<Self, Error> {
        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| Error::Config("store URL needs a scheme (e.g. `s3://`)".to_owned()))?;
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        if authority.contains('@') {
            return Err(Error::Config(
                "store URL must not contain credentials (user or password): they come from the \
                 environment / provider chain"
                    .to_owned(),
            ));
        }
        if rest.contains(['?', '#']) {
            return Err(Error::Config(
                "store URL must not have a query or fragment".to_owned(),
            ));
        }
        let store: Arc<dyn ObjectStore> = match scheme {
            "memory" => Arc::new(InMemory::new()),
            #[cfg(feature = "store-s3")]
            "s3" => {
                install_tls();
                Arc::new(
                    object_store::aws::AmazonS3Builder::from_env()
                        .with_url(url)
                        .build()
                        .map_err(config)?,
                )
            }
            #[cfg(feature = "store-gcs")]
            "gs" => {
                install_tls();
                Arc::new(
                    object_store::gcp::GoogleCloudStorageBuilder::from_env()
                        .with_url(url)
                        .build()
                        .map_err(config)?,
                )
            }
            #[cfg(feature = "store-azure")]
            "az" => {
                install_tls();
                Arc::new(
                    object_store::azure::MicrosoftAzureBuilder::from_env()
                        .with_url(url)
                        .build()
                        .map_err(config)?,
                )
            }
            other => {
                return Err(Error::Config(format!(
                    "unsupported store URL scheme `{other}`: use memory://, or s3:// gs:// az:// with the store-s3 / store-gcs / store-azure feature"
                )));
            }
        };
        Self::new(store, path)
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
        serde_json::from_slice(&bytes)
            .map_err(|e| corrupted(id, format!("malformed manifest.json: {e}")))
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

#[cfg(feature = "_store-cloud")]
fn install_tls() {
    // Fails only when a process-wide provider is already installed, which is then used as is.
    // ponytail: rustls deprecates the ring provider (no post-quantum key exchange); ring is the
    // chosen provider (no aws-lc / C toolchain), move to aws-lc-rs if PQ TLS becomes a requirement.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[cfg(feature = "_store-cloud")]
fn config(e: object_store::Error) -> Error {
    Error::Config(format!("cannot open object store: {e}"))
}

fn backend(e: object_store::Error) -> Error {
    StoreError::Backend(e.to_string()).into()
}

fn corrupted(id: &ArtifactId, reason: String) -> Error {
    StoreError::Corrupted { id: *id, reason }.into()
}

fn join_error(e: tokio::task::JoinError) -> Error {
    StoreError::Backend(e.to_string()).into()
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
            let entries = payload::collect_async(payload).await?;
            // Pass 1: hash, one file in memory at a time.
            let mut files = Vec::with_capacity(entries.len());
            for (rel, entry) in &entries {
                files.push(PayloadFile::from_bytes(rel.clone(), &entry.read().await?));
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
            writer.await.map_err(join_error)??;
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
    fn url_with_credentials_or_query_is_rejected() {
        for url in [
            "s3://AKIDEXAMPLE:topsecret@bucket/prefix",
            "s3://AKIDEXAMPLE@bucket",
            "memory://user:topsecret@x/",
            "az://container/prefix?sig=topsecret",
        ] {
            let err = ObjectArtifactStore::from_url(url).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{url}: {err:?}");
            let msg = err.to_string();
            assert!(!msg.contains("topsecret") && !msg.contains("AKID"), "{msg}");
        }
    }

    #[test]
    fn unsupported_scheme_is_rejected() {
        for url in ["ftp://host/x", "no-scheme", "file:///tmp/x"] {
            let err = ObjectArtifactStore::from_url(url).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{url}: {err:?}");
        }
    }
}
