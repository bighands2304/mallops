//! Remote sources of `std/ingest.csv` / `std/ingest.parquet` (#114): `path` as an `https://`,
//! `http://`, `s3://`, `gs://` or `az://` URL.
//!
//! The object is streamed into `<workdir>/source` (size-capped, hashed on the fly, bounded by a
//! total timeout) and then read like a local file. With `cache_by: content` (default)
//! `cache_policy` does the download and returns its BLAKE3 as `extra_hash`; `run` reuses the
//! file, so one download feeds both and the cached content is the content that gets ingested.
//! With `cache_by: etag` `cache_policy` only sends a HEAD and keys the cache on the strong `ETag`
//! (or version); `run` downloads with `If-Match` and refuses an object that changed meanwhile.
//!
//! Limits: no presigned/SAS URLs (a query or `@` is rejected), and `HttpStore` needs a
//! `Content-Length`, so chunked responses fail.

use std::fs::File;
use std::future::Future;
use std::io::Write as _;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::future::{Either, select};
use mallops_core::{CachePolicy, Context, Digest, Error};
use object_store::path::Path;
use object_store::{GetOptions, HeaderValue, ObjectMeta, ObjectStore, ObjectStoreExt};

use super::CacheBy;
use crate::store::{UrlParts, check_url, open, short_retry};

/// Name of the downloaded copy inside the block workdir.
const SOURCE_FILE: &str = "source";
/// Validator `policy` saw (`etag` mode), for `run` to download that very object.
const VALIDATOR_FILE: &str = "source.validator";
const DEFAULT_MAX_BYTES: u64 = 1 << 30;
const DEFAULT_TIMEOUT_SECS: u64 = 300;

/// A validated remote source.
#[derive(Debug)]
pub(crate) struct Remote {
    url: String,
    auth_secret: Option<String>,
    max_bytes: u64,
    timeout_secs: u64,
    cache_by: CacheBy,
}

/// Validates `url` and the remote-only options; no network, no credentials read.
///
/// Messages never repeat the URL (it may hold a credential pasted by mistake).
pub(crate) fn parse(
    url: &str,
    auth_secret: Option<&str>,
    max_bytes: Option<u64>,
    timeout_secs: Option<u64>,
    cache_by: CacheBy,
) -> Result<Remote, Error> {
    let err = |msg: &str| Error::Config(format!("invalid remote path: {msg}"));
    let UrlParts { scheme, path, .. } = check_url(url).map_err(err)?;
    let missing = |feature: &str| err(&format!("`{scheme}://` requires feature {feature}"));
    match scheme {
        "http" | "https" => {}
        "s3" if !cfg!(feature = "store-s3") => return Err(missing("store-s3")),
        "gs" if !cfg!(feature = "store-gcs") => return Err(missing("store-gcs")),
        "az" if !cfg!(feature = "store-azure") => return Err(missing("store-azure")),
        "s3" | "gs" | "az" => {}
        _ => return Err(err("`memory://` is not a source")),
    }
    if path.as_ref().is_empty() {
        return Err(err(
            "it needs a non-empty object key after the host or bucket",
        ));
    }
    if auth_secret.is_some() && scheme != "https" {
        return Err(Error::Config(
            "auth_secret is only allowed with an `https://` path (a secret must not travel in \
             clear text or be sent to a cloud store)"
                .to_owned(),
        ));
    }
    if max_bytes == Some(0) || timeout_secs == Some(0) {
        return Err(Error::Config(
            "max_bytes and timeout_secs must be greater than 0".to_owned(),
        ));
    }
    Ok(Remote {
        url: url.to_owned(),
        auth_secret: auth_secret.map(str::to_owned),
        max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
        timeout_secs: timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS),
        cache_by,
    })
}

/// Backend and key of `remote`: an HTTP(S) client with `auth` as the `Authorization` header, or
/// the cloud backend of [`open`].
fn open_remote(
    remote: &Remote,
    auth: Option<HeaderValue>,
) -> Result<(Arc<dyn ObjectStore>, Path), Error> {
    let UrlParts {
        scheme,
        bucket,
        path,
    } = check_url(&remote.url).map_err(|m| Error::Config(format!("invalid remote path: {m}")))?;
    if !matches!(scheme, "http" | "https") {
        return open(&remote.url, Some(remote.timeout_secs));
    }
    crate::install_tls();
    let mut options = object_store::ClientOptions::new().with_allow_http(scheme == "http");
    if let Some(mut v) = auth {
        v.set_sensitive(true);
        let mut h = object_store::HeaderMap::new();
        h.insert("authorization", v);
        options = options.with_default_headers(h);
    }
    let store = object_store::http::HttpBuilder::new()
        .with_url(format!("{scheme}://{bucket}"))
        .with_client_options(options)
        .with_retry(short_retry())
        .with_config(
            object_store::ClientConfigKey::Timeout,
            format!("{}s", remote.timeout_secs),
        )
        .build()
        .map_err(|_| Error::Config("cannot build the HTTP client".to_owned()))?;
    Ok((Arc::new(store), path))
}

/// `dest` with `.part` appended: where a download lands until it is verified.
fn part_path(dest: &FsPath) -> PathBuf {
    let mut p = dest.as_os_str().to_owned();
    p.push(".part");
    PathBuf::from(p)
}

/// Streams `key` of `store` into `dest`, returning the BLAKE3 of the content.
///
/// The bytes go to `dest.part`, renamed to `dest` once verified (and removed on error).
/// `max_bytes` is checked against the advertised size and again while counting bytes.
#[cfg(test)]
pub(crate) async fn fetch(
    store: &dyn ObjectStore,
    key: &Path,
    dest: &FsPath,
    max_bytes: u64,
) -> Result<Digest, Error> {
    fetch_checked(store, key, dest, max_bytes, None)
        .await
        .map(|(digest, _)| digest)
}

/// [`fetch`] that also returns the metadata of the response and, with `expect`, refuses an
/// object whose validator differs (`If-Match` for an `ETag`; a server may ignore it, so the
/// received validator is compared too).
async fn fetch_checked(
    store: &dyn ObjectStore,
    key: &Path,
    dest: &FsPath,
    max_bytes: u64,
    expect: Option<&Validator>,
) -> Result<(Digest, ObjectMeta), Error> {
    let part = part_path(dest);
    let done = stream_to(store, key, &part, max_bytes, expect)
        .await
        .and_then(|got| {
            std::fs::rename(&part, dest)
                .map(|()| got)
                .map_err(|e| Error::Runtime(format!("cannot download {key}: {e}")))
        });
    if done.is_err() {
        let _ = std::fs::remove_file(&part);
    }
    done
}

async fn stream_to(
    store: &dyn ObjectStore,
    key: &Path,
    part: &FsPath,
    max_bytes: u64,
    expect: Option<&Validator>,
) -> Result<(Digest, ObjectMeta), Error> {
    let fail = |e: &dyn std::fmt::Display| Error::Runtime(format!("cannot download {key}: {e}"));
    let too_big = || {
        Error::Runtime(format!(
            "remote source is larger than max_bytes ({max_bytes})"
        ))
    };
    let changed = || {
        Error::Runtime(
            "remote source changed between the cache check and the download; run again".to_owned(),
        )
    };
    let mut options = GetOptions::default();
    match expect {
        Some(Validator::ETag(e)) => options.if_match = Some(e.clone()),
        Some(Validator::Version(v)) => options.version = Some(v.clone()),
        None => {}
    }
    let got = match store.get_opts(key, options).await {
        Ok(got) => got,
        Err(object_store::Error::Precondition { .. }) => return Err(changed()),
        Err(e) => return Err(fail(&e)),
    };
    if let Some(v) = expect
        && !v.matches(&got.meta)
    {
        return Err(changed());
    }
    let meta = got.meta.clone();
    let size = meta.size;
    if size > max_bytes {
        return Err(too_big());
    }
    let mut file = File::create(part).map_err(|e| fail(&e))?;
    let mut hasher = blake3::Hasher::new();
    let mut total = 0u64;
    let mut stream = got.into_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| fail(&e))?;
        total = total.saturating_add(chunk.len() as u64);
        if total > max_bytes {
            return Err(too_big());
        }
        hasher.update(&chunk);
        // ponytail: blocking write on the async thread, one chunk (~8 KiB-1 MiB) at a time.
        file.write_all(&chunk).map_err(|e| fail(&e))?;
    }
    if total != size {
        return Err(fail(&format!("truncated body ({total} of {size} bytes)")));
    }
    Ok((Digest::from_bytes(*hasher.finalize().as_bytes()), meta))
}

/// What a HEAD told about the object, kept to refuse a different one at download time.
#[derive(Debug, PartialEq, Eq)]
enum Validator {
    /// Strong `ETag`, also sent as `If-Match`.
    ETag(String),
    /// Backend version id (no conditional GET for it: only compared).
    Version(String),
}

impl Validator {
    /// The strong `ETag` of `meta`, else its version; a weak (`W/`) `ETag` is no validator.
    fn of(meta: &ObjectMeta) -> Option<Self> {
        strong_etag(meta)
            .map(|e| Self::ETag(e.to_owned()))
            .or_else(|| {
                meta.version
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .map(|v| Self::Version(v.to_owned()))
            })
    }

    fn value(&self) -> &str {
        match self {
            Self::ETag(v) | Self::Version(v) => v,
        }
    }

    fn matches(&self, meta: &ObjectMeta) -> bool {
        match self {
            Self::ETag(e) => meta.e_tag.as_deref() == Some(e),
            Self::Version(v) => meta.version.as_deref() == Some(v),
        }
    }

    /// `etag:<v>` / `version:<v>`, the content of the validator file.
    fn encode(&self) -> String {
        match self {
            Self::ETag(v) => format!("etag:{v}"),
            Self::Version(v) => format!("version:{v}"),
        }
    }

    fn decode(s: &str) -> Option<Self> {
        s.strip_prefix("etag:")
            .map(|v| Self::ETag(v.to_owned()))
            .or_else(|| {
                s.strip_prefix("version:")
                    .map(|v| Self::Version(v.to_owned()))
            })
    }
}

fn strong_etag(meta: &ObjectMeta) -> Option<&str> {
    meta.e_tag
        .as_deref()
        .filter(|e| !e.is_empty() && !e.starts_with("W/"))
}

/// `extra_hash` of an `etag` source: BLAKE3 of a domain tag and the length-prefixed `source`,
/// validator and `size`.
fn etag_digest(source: &str, validator: &str, size: u64) -> Digest {
    let mut h = blake3::Hasher::new();
    h.update(b"mallops/ingest/etag/v1");
    for field in [source.as_bytes(), validator.as_bytes(), &size.to_le_bytes()] {
        h.update(&(field.len() as u64).to_le_bytes());
        h.update(field);
    }
    Digest::from_bytes(*h.finalize().as_bytes())
}

/// Runs `work` under the total timeout of `remote` and `ctx.cancel()`.
async fn bounded<T>(
    ctx: &Context,
    remote: &Remote,
    work: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let timeout = Duration::from_secs(remote.timeout_secs);
    let work = Box::pin(tokio::time::timeout(timeout, work));
    match select(work, Box::pin(ctx.cancel().cancelled())).await {
        Either::Left((done, _)) => done.unwrap_or_else(|_| {
            Err(Error::Runtime(format!(
                "remote request timed out after {}s",
                remote.timeout_secs
            )))
        }),
        Either::Right(_) => Err(Error::Cancelled),
    }
}

/// Client and key of `remote`, with its `auth_secret` (if any) read from `ctx`.
fn open_for(ctx: &Context, remote: &Remote) -> Result<(Arc<dyn ObjectStore>, Path), Error> {
    if ctx.cancel().is_cancelled() {
        return Err(Error::Cancelled);
    }
    let auth = match &remote.auth_secret {
        Some(name) => {
            let mut v = HeaderValue::from_str(ctx.secret(name)?.expose()).map_err(|_| {
                Error::Config("auth_secret is not a valid HTTP header value".to_owned())
            })?;
            v.set_sensitive(true);
            Some(v)
        }
        None => None,
    };
    open_remote(remote, auth)
}

/// Downloads `remote` to `dest` under the total timeout and `ctx.cancel()`.
async fn download(
    ctx: &Context,
    remote: &Remote,
    dest: &FsPath,
    expect: Option<&Validator>,
) -> Result<(Digest, ObjectMeta), Error> {
    let (store, key) = open_for(ctx, remote)?;
    let done = bounded(
        ctx,
        remote,
        fetch_checked(&*store, &key, dest, remote.max_bytes, expect),
    )
    .await;
    if done.is_err() {
        // A timed-out or cancelled fetch is dropped mid-way and cannot clean up itself.
        let _ = std::fs::remove_file(part_path(dest));
    }
    done
}

/// HEAD of `remote`, with the same timeout, cancellation and `auth_secret` as [`download`].
async fn head(ctx: &Context, remote: &Remote) -> Result<ObjectMeta, Error> {
    let (store, key) = open_for(ctx, remote)?;
    bounded(ctx, remote, async {
        store
            .head(&key)
            .await
            .map_err(|e| Error::Runtime(format!("cannot check {key}: {e}")))
    })
    .await
}

/// Cache policy of a remote source.
///
/// `content`: downloads into the workdir and hashes the content. `etag`: a HEAD gives the
/// validator (kept in the workdir for `run`) and nothing is downloaded; without a usable HEAD
/// the object is downloaded, keyed by its strong `ETag` if the GET carries one (so a transient
/// HEAD failure does not change the key), else by its content.
pub(crate) async fn policy(ctx: &Context, remote: &Remote) -> Result<CachePolicy, Error> {
    let source = ctx.workdir().join(SOURCE_FILE);
    let validator = ctx.workdir().join(VALIDATOR_FILE);
    // A leftover of an earlier call must not be mistaken for this one's result.
    let _ = std::fs::remove_file(&validator);
    if remote.cache_by == CacheBy::Etag {
        let _ = std::fs::remove_file(&source);
        match head(ctx, remote).await {
            Ok(meta) => {
                if let Some(v) = Validator::of(&meta) {
                    std::fs::write(&validator, v.encode()).map_err(|e| {
                        Error::Runtime(format!("cannot write {}: {e}", VALIDATOR_FILE))
                    })?;
                    return Ok(deterministic(etag_digest(
                        &remote.url,
                        v.value(),
                        meta.size,
                    )));
                }
            }
            Err(e @ (Error::Cancelled | Error::Config(_) | Error::Secret(_))) => return Err(e),
            // A failed HEAD (503, no HEAD support, timeout) falls back to the download.
            Err(_) => {}
        }
    }
    let (digest, meta) = download(ctx, remote, &source, None).await?;
    if remote.cache_by == CacheBy::Etag
        && let Some(v) = Validator::of(&meta)
    {
        return Ok(deterministic(etag_digest(
            &remote.url,
            v.value(),
            meta.size,
        )));
    }
    Ok(deterministic(digest))
}

fn deterministic(digest: Digest) -> CachePolicy {
    CachePolicy::Deterministic {
        extra_hash: Some(digest),
    }
}

/// Local copy of the source: the file `policy` downloaded, or a download now (cache bypassed, or
/// an `etag` hit that skipped it) refused if the object is no longer the one `policy` saw.
pub(crate) async fn local(ctx: &Context, remote: &Remote) -> Result<PathBuf, Error> {
    let dest = ctx.workdir().join(SOURCE_FILE);
    if !dest.exists() {
        let expect = std::fs::read_to_string(ctx.workdir().join(VALIDATOR_FILE))
            .ok()
            .and_then(|s| Validator::decode(&s));
        download(ctx, remote, &dest, expect.as_ref()).await?;
    }
    Ok(dest)
}

#[cfg(test)]
pub(crate) mod testutil {
    //! Local HTTP server and output committing shared by the ingest tests.

    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    use mallops_core::{
        ArtifactId, ArtifactStore, BlockOutcome, DraftPayload, MemoryStore, PayloadSource,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::ingest::OUTPUT;

    pub(crate) struct TestServer {
        pub(crate) addr: SocketAddr,
        #[allow(dead_code)] // changed by the csv tests only
        pub(crate) body: Arc<Mutex<Vec<u8>>>,
        /// Request heads (request line + headers) in arrival order.
        pub(crate) requests: Arc<Mutex<Vec<String>>>,
        /// Behavior knobs of the `etag` tests.
        pub(crate) knobs: Arc<Mutex<Knobs>>,
    }

    /// What the server answers beyond the body.
    #[derive(Default)]
    pub(crate) struct Knobs {
        /// `ETag` header of HEAD and GET (verbatim, e.g. `"v1"` with its quotes or `W/"v1"`).
        pub(crate) etag: Option<String>,
        /// `ETag` of GET when it differs from HEAD's (`Some(None)`: no header).
        pub(crate) get_etag: Option<Option<String>>,
        /// Status of HEAD (default 200).
        pub(crate) head_status: Option<u16>,
        /// Answer 412 to a GET whose `If-Match` is not its `ETag`.
        pub(crate) honor_if_match: bool,
    }

    impl TestServer {
        pub(crate) fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
        }

        /// Number of requests received with `method` (`HEAD` / `GET`).
        #[allow(dead_code)] // used by the etag tests only
        pub(crate) fn count(&self, method: &str) -> usize {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.starts_with(method))
                .count()
        }
    }

    /// Serves `body` (with `Content-Length`) to every GET / HEAD on 127.0.0.1.
    pub(crate) async fn serve(body: Vec<u8>) -> TestServer {
        spawn(body, false).await
    }

    /// Reads every request head and never answers.
    #[allow(dead_code)] // used by the csv tests only
    pub(crate) async fn serve_stalled() -> TestServer {
        spawn(Vec::new(), true).await
    }

    async fn spawn(body: Vec<u8>, stall: bool) -> TestServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = Arc::new(Mutex::new(body));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let knobs = Arc::new(Mutex::new(Knobs::default()));
        let (b, r, k) = (Arc::clone(&body), Arc::clone(&requests), Arc::clone(&knobs));
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (b, r, k) = (Arc::clone(&b), Arc::clone(&r), Arc::clone(&k));
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => head.extend_from_slice(&buf[..n]),
                        }
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let is_head = head.starts_with("HEAD");
                    r.lock().unwrap().push(head.clone());
                    if stall {
                        std::future::pending::<()>().await;
                    }
                    let body = b.lock().unwrap().clone();
                    let (status, etag) = {
                        let k = k.lock().unwrap();
                        let etag = match (&k.get_etag, is_head) {
                            (Some(e), false) => e.clone(),
                            _ => k.etag.clone(),
                        };
                        let if_match = head.lines().find_map(|l| {
                            l.to_lowercase()
                                .starts_with("if-match:")
                                .then(|| l[9..].trim().to_owned())
                        });
                        let status = match (is_head, k.head_status, &if_match) {
                            (true, Some(s), _) => s,
                            (false, _, Some(m)) if k.honor_if_match && Some(m) != etag.as_ref() => {
                                412
                            }
                            _ => 200,
                        };
                        (status, etag)
                    };
                    let etag = etag.map(|e| format!("ETag: {e}\r\n")).unwrap_or_default();
                    let mut resp = format!(
                        "HTTP/1.1 {status} X\r\n{etag}Content-Length: {}\r\nConnection: close\r\n\r\n",
                        if status == 200 { body.len() } else { 0 }
                    )
                    .into_bytes();
                    if !is_head && status == 200 {
                        resp.extend_from_slice(&body);
                    }
                    let _ = sock.write_all(&resp).await;
                });
            }
        });
        TestServer {
            addr,
            body,
            requests,
            knobs,
        }
    }

    /// Commits the `dataset` output of `outcome` to a fresh [`MemoryStore`] and returns its id.
    pub(crate) async fn commit(outcome: BlockOutcome) -> ArtifactId {
        let BlockOutcome::Produced(drafts) = outcome else {
            panic!("expected Produced")
        };
        let draft = drafts.get(OUTPUT).expect("dataset draft");
        let DraftPayload::File(path) = &draft.payload else {
            panic!("expected a file")
        };
        MemoryStore::new()
            .put(draft.manifest.clone(), PayloadSource::File(path))
            .await
            .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures_util::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{GetOptions, GetResult, GetResultPayload, ListResult, ObjectMeta};

    use super::testutil::serve;
    use super::*;

    /// An in-memory store that advertises `declared` bytes whatever the object holds, and records
    /// whether the body stream was ever polled.
    #[derive(Debug)]
    struct FakeStore {
        inner: InMemory,
        declared: u64,
        polled: Arc<AtomicBool>,
    }

    impl std::fmt::Display for FakeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FakeStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FakeStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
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
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let mut got = self.inner.get_opts(location, options).await?;
            got.meta.size = self.declared;
            // `File` exists only with object_store's `fs` feature, which feature unification may add.
            #[allow(irrefutable_let_patterns)]
            if let GetResultPayload::Stream(s) = got.payload {
                let polled = Arc::clone(&self.polled);
                got.payload = GetResultPayload::Stream(
                    s.map(move |chunk| {
                        polled.store(true, Ordering::SeqCst);
                        chunk
                    })
                    .boxed(),
                );
            }
            Ok(got)
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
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

    /// A store holding `body` under `key` but advertising `declared` bytes.
    async fn fake(key: &Path, body: Vec<u8>, declared: u64) -> (FakeStore, Arc<AtomicBool>) {
        let polled = Arc::new(AtomicBool::new(false));
        let store = FakeStore {
            inner: InMemory::new(),
            declared,
            polled: Arc::clone(&polled),
        };
        store.inner.put(key, body.into()).await.unwrap();
        (store, polled)
    }

    #[tokio::test]
    async fn ingest_remote_fetch_streams_to_file_and_hashes() {
        let store = InMemory::new();
        let key = Path::from("data/a.csv");
        store
            .put(&key, b"a,b\n1,2\n".to_vec().into())
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        let digest = fetch(&store, &key, &dest, 1024).await.unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"a,b\n1,2\n");
        assert_eq!(digest, super::super::hash_file(&dest).unwrap());
        assert!(!part_path(&dest).exists());
    }

    #[tokio::test]
    async fn ingest_remote_fetch_enforces_max_bytes_and_missing_key() {
        let store = InMemory::new();
        let key = Path::from("big");
        store.put(&key, vec![0u8; 100].into()).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        assert!(fetch(&store, &key, &dest, 100).await.is_ok());
        std::fs::remove_file(&dest).unwrap();
        let err = fetch(&store, &key, &dest, 99).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("max_bytes")),
            "{err}"
        );
        let err = fetch(&store, &Path::from("nope"), &dest, 99)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err}");
        assert!(!dest.exists() && !part_path(&dest).exists());
    }

    #[tokio::test]
    async fn ingest_remote_fetch_rejects_by_advertised_size_before_reading_the_body() {
        let key = Path::from("big");
        let (store, polled) = fake(&key, vec![0u8; 100], 100).await;
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        let err = fetch(&store, &key, &dest, 99).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("max_bytes")),
            "{err}"
        );
        assert!(!polled.load(Ordering::SeqCst), "the body was read");
        assert!(!dest.exists() && !part_path(&dest).exists());
    }

    #[tokio::test]
    async fn ingest_remote_fetch_counts_bytes_when_the_advertised_size_lies_low() {
        let key = Path::from("big");
        let (store, _) = fake(&key, vec![0u8; 100], 10).await;
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        let err = fetch(&store, &key, &dest, 50).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("max_bytes")),
            "{err}"
        );
        assert!(!dest.exists() && !part_path(&dest).exists());
    }

    #[tokio::test]
    async fn ingest_remote_fetch_rejects_a_truncated_body() {
        let key = Path::from("short");
        let (store, _) = fake(&key, vec![0u8; 100], 200).await;
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        let err = fetch(&store, &key, &dest, 1000).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("truncated")),
            "{err}"
        );
        assert!(!dest.exists() && !part_path(&dest).exists());
    }

    #[test]
    fn ingest_remote_parse_rejects_bad_urls_without_echoing_them() {
        for url in [
            "https://user:pw@host/a.csv",
            "https://host/a.csv?X-Amz-Signature=abc",
            "https://host/a.csv#frag",
            "https://host",
            "https://host/",
            "https:///a.csv",
            "gs:///a.csv",
            "s3:///a.csv",
            "https://bad host/a.csv",
            "gs://bad!bkt/a.csv",
            "https://host/a/../b.csv",
            "https://host/a//b.csv",
            "gs://bkt/a/../b.csv",
            "memory://bucket/a",
            "ftp://host/a",
            "s3://bucket",
        ] {
            let err = parse(url, None, None, None, CacheBy::Content).unwrap_err();
            let Error::Config(msg) = &err else {
                panic!("{err}")
            };
            assert!(
                !msg.contains("host/") && !msg.contains("pw") && !msg.contains("Signature"),
                "{msg}"
            );
        }
        let auth = Some("tok");
        assert!(matches!(
            parse("http://h/a", auth, None, None, CacheBy::Content),
            Err(Error::Config(_))
        ));
        assert!(matches!(
            parse("s3://b/a", auth, None, None, CacheBy::Content),
            Err(Error::Config(_))
        ));
        assert!(parse("https://h/a", auth, None, None, CacheBy::Content).is_ok());
        for (max, timeout) in [(Some(0), None), (None, Some(0))] {
            assert!(matches!(
                parse("https://h/a", None, max, timeout, CacheBy::Content),
                Err(Error::Config(_))
            ));
        }
    }

    fn ctx(dir: &FsPath, name: &str) -> Context {
        let workdir = dir.join(name);
        std::fs::create_dir(&workdir).unwrap();
        Context::new(
            mallops_core::RunId::new(),
            workdir,
            Arc::new(mallops_core::MemoryStore::new()),
            serde_json::Value::Null,
            mallops_core::CancelSource::new().token(),
            Arc::new(mallops_core::MemorySecretProvider::default()),
        )
    }

    fn etag_remote(server: &super::testutil::TestServer) -> Remote {
        parse(
            &server.url("/d.csv"),
            None,
            Some(100),
            Some(10),
            CacheBy::Etag,
        )
        .unwrap()
    }

    fn extra(p: CachePolicy) -> Digest {
        let CachePolicy::Deterministic {
            extra_hash: Some(d),
        } = p
        else {
            panic!("expected a deterministic policy with extra_hash")
        };
        d
    }

    #[tokio::test]
    async fn ingest_remote_etag_unchanged_is_a_head_without_get_and_changed_is_a_miss() {
        let server = serve(b"a,b\n1,2\n".to_vec()).await;
        server.knobs.lock().unwrap().etag = Some("\"v1\"".into());
        let remote = etag_remote(&server);
        let dir = tempfile::tempdir().unwrap();
        let h1 = extra(policy(&ctx(dir.path(), "a"), &remote).await.unwrap());
        let h2 = extra(policy(&ctx(dir.path(), "b"), &remote).await.unwrap());
        assert_eq!(h1, h2);
        assert_eq!((server.count("HEAD"), server.count("GET")), (2, 0));
        server.knobs.lock().unwrap().etag = Some("\"v2\"".into());
        let h3 = extra(policy(&ctx(dir.path(), "c"), &remote).await.unwrap());
        assert_ne!(h1, h3);
        // The domain-separated formula: source, validator, size.
        assert_eq!(h3, etag_digest(&server.url("/d.csv"), "\"v2\"", 8));
        assert_eq!(server.count("GET"), 0);
    }

    #[tokio::test]
    async fn ingest_remote_etag_weak_or_missing_falls_back_to_the_content_hash() {
        let body = b"a,b\n1,2\n".to_vec();
        let server = serve(body.clone()).await;
        let remote = etag_remote(&server);
        let dir = tempfile::tempdir().unwrap();
        let content = blake3::hash(&body);
        for (i, etag) in [None, Some("W/\"v1\"".to_owned())].into_iter().enumerate() {
            server.knobs.lock().unwrap().etag = etag;
            let c = ctx(dir.path(), &format!("w{i}"));
            let h = extra(policy(&c, &remote).await.unwrap());
            assert_eq!(h, Digest::from_bytes(*content.as_bytes()));
            assert!(c.workdir().join(SOURCE_FILE).exists(), "downloaded");
        }
    }

    #[tokio::test]
    async fn ingest_remote_etag_failed_head_keys_on_the_get_etag_like_a_successful_one() {
        let server = serve(b"a,b\n1,2\n".to_vec()).await;
        server.knobs.lock().unwrap().etag = Some("\"v1\"".into());
        let remote = etag_remote(&server);
        let dir = tempfile::tempdir().unwrap();
        let ok = extra(policy(&ctx(dir.path(), "a"), &remote).await.unwrap());
        server.knobs.lock().unwrap().head_status = Some(503);
        let c = ctx(dir.path(), "b");
        let degraded = extra(policy(&c, &remote).await.unwrap());
        assert_eq!(ok, degraded);
        assert_eq!(server.count("GET"), 1);
        assert!(c.workdir().join(SOURCE_FILE).exists());
        // No strong ETag on the GET either: the content hash.
        server.knobs.lock().unwrap().etag = None;
        let h = extra(policy(&ctx(dir.path(), "c"), &remote).await.unwrap());
        assert_eq!(
            h,
            Digest::from_bytes(*blake3::hash(b"a,b\n1,2\n").as_bytes())
        );
    }

    #[tokio::test]
    async fn ingest_remote_etag_run_refuses_an_object_that_changed_after_the_head() {
        let server = serve(b"a,b\n1,2\n".to_vec()).await;
        server.knobs.lock().unwrap().etag = Some("\"v1\"".into());
        let remote = etag_remote(&server);
        let dir = tempfile::tempdir().unwrap();

        // Unchanged: `run` downloads once, with If-Match.
        let c = ctx(dir.path(), "ok");
        policy(&c, &remote).await.unwrap();
        let path = local(&c, &remote).await.unwrap();
        assert_eq!(std::fs::read(path).unwrap(), b"a,b\n1,2\n");
        let reqs = server.requests.lock().unwrap().clone();
        assert!(
            reqs.iter()
                .any(|r| { r.starts_with("GET") && r.to_lowercase().contains("if-match: \"v1\"") })
        );

        // A server that ignores If-Match and sends another ETag, then one that answers 412.
        for honor in [false, true] {
            let c = ctx(dir.path(), &format!("moved{honor}"));
            server.knobs.lock().unwrap().etag = Some("\"v1\"".into());
            policy(&c, &remote).await.unwrap();
            {
                let mut k = server.knobs.lock().unwrap();
                k.get_etag = Some(Some("\"v2\"".into()));
                k.honor_if_match = honor;
            }
            let err = local(&c, &remote).await.unwrap_err();
            assert!(
                matches!(&err, Error::Runtime(m) if m.contains("changed") && !m.contains("127.0.0.1")),
                "{err}"
            );
            assert!(!c.workdir().join(SOURCE_FILE).exists());
        }
    }

    #[tokio::test]
    async fn ingest_remote_etag_head_respects_cancellation_without_get() {
        let stalled = super::testutil::serve_stalled().await;
        let remote = etag_remote(&stalled);
        let dir = tempfile::tempdir().unwrap();
        let workdir = dir.path().join("cancel");
        std::fs::create_dir(&workdir).unwrap();
        let source = mallops_core::CancelSource::new();
        let c = Context::new(
            mallops_core::RunId::new(),
            workdir,
            Arc::new(mallops_core::MemoryStore::new()),
            serde_json::Value::Null,
            source.token(),
            Arc::new(mallops_core::MemorySecretProvider::default()),
        );
        let trigger = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            source.cancel();
        });
        let err = policy(&c, &remote).await.unwrap_err();
        trigger.await.unwrap();
        assert!(matches!(err, Error::Cancelled), "{err}");
        assert_eq!(stalled.count("GET"), 0);
    }

    #[test]
    fn ingest_remote_validator_handles_etag_version_and_empty_values() {
        let mut meta = ObjectMeta {
            location: Path::from("k"),
            last_modified: Default::default(),
            size: 10,
            e_tag: Some("\"abc\"".into()),
            version: Some("v1".into()),
        };
        assert_eq!(
            Validator::of(&meta),
            Some(Validator::ETag("\"abc\"".into()))
        );

        meta.e_tag = Some("W/\"abc\"".into());
        assert_eq!(Validator::of(&meta), Some(Validator::Version("v1".into())));

        meta.e_tag = Some(String::new());
        assert_eq!(Validator::of(&meta), Some(Validator::Version("v1".into())));

        meta.version = Some(String::new());
        assert_eq!(Validator::of(&meta), None);

        for v in [
            Validator::ETag("\"abc\"".into()),
            Validator::Version("v1".into()),
        ] {
            assert_eq!(Validator::decode(&v.encode()), Some(v));
        }
    }

    #[tokio::test]
    async fn ingest_remote_http_sends_authorization_header_and_downloads() {
        let server = serve(b"hello".to_vec()).await;
        let remote = parse(
            &server.url("/dir/f.txt"),
            None,
            Some(10),
            Some(10),
            CacheBy::Content,
        )
        .unwrap();
        let auth = HeaderValue::from_static("Bearer s3cr3t-token");
        let (store, key) = open_remote(&remote, Some(auth)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        fetch(&*store, &key, &dest, 10).await.unwrap();
        assert_eq!(std::fs::read(dest).unwrap(), b"hello");
        let reqs = server.requests.lock().unwrap();
        assert!(reqs.iter().any(|r| r.starts_with("GET /dir/f.txt")));
        assert!(reqs.iter().all(|r| {
            r.to_lowercase()
                .contains("authorization: bearer s3cr3t-token")
        }));
        assert!(!format!("{store:?}").contains("s3cr3t"));
    }

    #[tokio::test]
    async fn ingest_remote_http_redirect_to_another_origin_drops_authorization() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let target = serve(b"hello".to_vec()).await;
        let redirector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raddr = redirector.local_addr().unwrap();
        let location = target.url("/x");
        let first_hop = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = std::sync::Arc::clone(&first_hop);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = redirector.accept().await else {
                    return;
                };
                let location = location.clone();
                let seen = std::sync::Arc::clone(&seen);
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => head.extend_from_slice(&buf[..n]),
                        }
                    }
                    seen.lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&head).to_lowercase());
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        let remote = parse(
            &format!("http://{raddr}/f.txt"),
            None,
            Some(10),
            Some(10),
            CacheBy::Content,
        )
        .unwrap();
        let auth = HeaderValue::from_static("Bearer s3cr3t-token");
        let (store, key) = open_remote(&remote, Some(auth)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        fetch(&*store, &key, &dest, 10).await.unwrap();
        assert_eq!(std::fs::read(dest).unwrap(), b"hello");
        assert!(
            first_hop
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.contains("authorization: bearer s3cr3t-token")),
            "Authorization was not sent to the first hop"
        );
        let reqs = target.requests.lock().unwrap();
        assert!(!reqs.is_empty(), "the redirect was not followed");
        assert!(
            reqs.iter()
                .all(|r| !r.to_lowercase().contains("authorization")),
            "Authorization reached another origin: {reqs:?}"
        );
    }
}
