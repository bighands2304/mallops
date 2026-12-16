//! Remote sources of `std/ingest.csv` / `std/ingest.parquet` (#114): `path` as an `https://`,
//! `http://`, `s3://`, `gs://` or `az://` URL.
//!
//! The object is streamed into `<workdir>/source` (size-capped, hashed on the fly, bounded by a
//! total timeout) and then read like a local file. `cache_policy` does the download and returns
//! its BLAKE3 as `extra_hash`; `run` reuses the file, so one download feeds both and the cached
//! content is the content that gets ingested.
//!
//! Limits: no presigned/SAS URLs (a query or `@` is rejected), and `HttpStore` needs a
//! `Content-Length`, so chunked responses fail.

use std::fs::File;
use std::io::Write as _;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::future::{Either, select};
use mallops_core::{CachePolicy, Context, Digest, Error};
use object_store::path::Path;
use object_store::{HeaderValue, ObjectStore, ObjectStoreExt};

use crate::store::{UrlParts, check_url, open, short_retry};

/// Name of the downloaded copy inside the block workdir.
const SOURCE_FILE: &str = "source";
const DEFAULT_MAX_BYTES: u64 = 1 << 30;
const DEFAULT_TIMEOUT_SECS: u64 = 300;

/// A validated remote source.
#[derive(Debug)]
pub(crate) struct Remote {
    url: String,
    auth_secret: Option<String>,
    max_bytes: u64,
    timeout_secs: u64,
}

/// Validates `url` and the remote-only options; no network, no credentials read.
///
/// Messages never repeat the URL (it may hold a credential pasted by mistake).
pub(crate) fn parse(
    url: &str,
    auth_secret: Option<&str>,
    max_bytes: Option<u64>,
    timeout_secs: Option<u64>,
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
pub(crate) async fn fetch(
    store: &dyn ObjectStore,
    key: &Path,
    dest: &FsPath,
    max_bytes: u64,
) -> Result<Digest, Error> {
    let part = part_path(dest);
    let done = stream_to(store, key, &part, max_bytes)
        .await
        .and_then(|digest| {
            std::fs::rename(&part, dest)
                .map(|()| digest)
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
) -> Result<Digest, Error> {
    let fail = |e: &dyn std::fmt::Display| Error::Runtime(format!("cannot download {key}: {e}"));
    let too_big = || {
        Error::Runtime(format!(
            "remote source is larger than max_bytes ({max_bytes})"
        ))
    };
    let got = store.get(key).await.map_err(|e| fail(&e))?;
    let size = got.meta.size;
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
    Ok(Digest::from_bytes(*hasher.finalize().as_bytes()))
}

/// Downloads `remote` to `dest` under the total timeout and `ctx.cancel()`.
async fn download(ctx: &Context, remote: &Remote, dest: &FsPath) -> Result<Digest, Error> {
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
    let (store, key) = open_remote(remote, auth)?;
    let timeout = Duration::from_secs(remote.timeout_secs);
    let work = Box::pin(tokio::time::timeout(
        timeout,
        fetch(&*store, &key, dest, remote.max_bytes),
    ));
    let done = match select(work, Box::pin(ctx.cancel().cancelled())).await {
        Either::Left((done, _)) => done.unwrap_or_else(|_| {
            Err(Error::Runtime(format!(
                "download timed out after {}s",
                remote.timeout_secs
            )))
        }),
        Either::Right(_) => Err(Error::Cancelled),
    };
    if done.is_err() {
        // A timed-out or cancelled fetch is dropped mid-way and cannot clean up itself.
        let _ = std::fs::remove_file(part_path(dest));
    }
    done
}

/// Cache policy of a remote source: downloads into the workdir and hashes the content.
// ponytail: a cache hit still downloads the whole object; an ETag/Last-Modified shortcut is v0.3.
pub(crate) async fn policy(ctx: &Context, remote: &Remote) -> Result<CachePolicy, Error> {
    let digest = download(ctx, remote, &ctx.workdir().join(SOURCE_FILE)).await?;
    Ok(CachePolicy::Deterministic {
        extra_hash: Some(digest),
    })
}

/// Local copy of the source: the file `policy` downloaded, or a fresh download if the cache was
/// bypassed (`cache_policy` not called).
pub(crate) async fn local(ctx: &Context, remote: &Remote) -> Result<PathBuf, Error> {
    let dest = ctx.workdir().join(SOURCE_FILE);
    if !dest.exists() {
        download(ctx, remote, &dest).await?;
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
    }

    impl TestServer {
        pub(crate) fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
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
        let (b, r) = (Arc::clone(&body), Arc::clone(&requests));
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (b, r) = (Arc::clone(&b), Arc::clone(&r));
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
                    r.lock().unwrap().push(head);
                    if stall {
                        std::future::pending::<()>().await;
                    }
                    let body = b.lock().unwrap().clone();
                    let mut resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .into_bytes();
                    if !is_head {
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
            let err = parse(url, None, None, None).unwrap_err();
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
            parse("http://h/a", auth, None, None),
            Err(Error::Config(_))
        ));
        assert!(matches!(
            parse("s3://b/a", auth, None, None),
            Err(Error::Config(_))
        ));
        assert!(parse("https://h/a", auth, None, None).is_ok());
        for (max, timeout) in [(Some(0), None), (None, Some(0))] {
            assert!(matches!(
                parse("https://h/a", None, max, timeout),
                Err(Error::Config(_))
            ));
        }
    }

    #[tokio::test]
    async fn ingest_remote_http_sends_authorization_header_and_downloads() {
        let server = serve(b"hello".to_vec()).await;
        let remote = parse(&server.url("/dir/f.txt"), None, Some(10), Some(10)).unwrap();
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
        let remote = parse(&format!("http://{raddr}/f.txt"), None, Some(10), Some(10)).unwrap();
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
