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
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::future::{Either, select};
use mallops_core::{CachePolicy, CancelToken, Context, Digest, Error};
use object_store::path::Path;
use object_store::{HeaderValue, ObjectStore, ObjectStoreExt};

use super::RemoteOpts;
use crate::store::open;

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
pub(crate) fn parse(url: &str, opts: &RemoteOpts<'_>) -> Result<Remote, Error> {
    let err = |msg: &str| Error::Config(format!("invalid remote path: {msg}"));
    if url.contains('@') {
        return Err(err(
            "it must not contain credentials (user or password); use `auth_secret` for HTTPS \
             or the cloud provider's environment",
        ));
    }
    if url.contains(['?', '#']) {
        return Err(err(
            "it must not have a query or fragment (presigned / SAS URLs are not supported)",
        ));
    }
    let (scheme, rest) = url.split_once("://").unwrap_or_default();
    let missing = |feature: &str| err(&format!("`{scheme}://` requires feature {feature}"));
    match scheme {
        "http" | "https" => {}
        "s3" if !cfg!(feature = "store-s3") => return Err(missing("store-s3")),
        "gs" if !cfg!(feature = "store-gcs") => return Err(missing("store-gcs")),
        "az" if !cfg!(feature = "store-azure") => return Err(missing("store-azure")),
        "s3" | "gs" | "az" => {}
        "memory" => return Err(err("`memory://` is not a source")),
        _ => {
            return Err(err(
                "unsupported scheme: use https://, http://, s3://, gs:// or az://",
            ));
        }
    }
    if rest
        .split_once('/')
        .is_none_or(|(_, key)| key.trim_matches('/').is_empty())
    {
        return Err(err(
            "it needs a non-empty object key after the host or bucket",
        ));
    }
    if opts.auth_secret.is_some() && scheme != "https" {
        return Err(Error::Config(
            "auth_secret is only allowed with an `https://` path (a secret must not travel in \
             clear text or be sent to a cloud store)"
                .to_owned(),
        ));
    }
    if opts.max_bytes == Some(0) || opts.timeout_secs == Some(0) {
        return Err(Error::Config(
            "max_bytes and timeout_secs must be greater than 0".to_owned(),
        ));
    }
    Ok(Remote {
        url: url.to_owned(),
        auth_secret: opts.auth_secret.map(str::to_owned),
        max_bytes: opts.max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
        timeout_secs: opts.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS),
    })
}

/// Streams `key` of `store` into `dest`, returning the BLAKE3 of the content.
///
/// `max_bytes` is checked against the advertised size and again while counting bytes.
pub(crate) async fn fetch(
    store: &dyn ObjectStore,
    key: &Path,
    dest: &FsPath,
    max_bytes: u64,
    cancel: &CancelToken,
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
    let mut file = File::create(dest).map_err(|e| fail(&e))?;
    let mut hasher = blake3::Hasher::new();
    let mut total = 0u64;
    let mut stream = got.into_stream();
    while let Some(chunk) = stream.next().await {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let chunk = chunk.map_err(|e| fail(&e))?;
        total += chunk.len() as u64;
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
    let (store, key) = open(&remote.url, auth, Some(remote.timeout_secs))?;
    let timeout = Duration::from_secs(remote.timeout_secs);
    let work = Box::pin(tokio::time::timeout(
        timeout,
        fetch(&*store, &key, dest, remote.max_bytes, ctx.cancel()),
    ));
    match select(work, Box::pin(ctx.cancel().cancelled())).await {
        Either::Left((done, _)) => done.map_err(|_| {
            Error::Runtime(format!("download timed out after {}s", remote.timeout_secs))
        })?,
        Either::Right(_) => Err(Error::Cancelled),
    }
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
    use mallops_core::CancelSource;
    use object_store::memory::InMemory;

    use super::testutil::serve;
    use super::*;

    fn cancel() -> CancelToken {
        CancelSource::new().token()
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
        let digest = fetch(&store, &key, &dest, 1024, &cancel()).await.unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"a,b\n1,2\n");
        assert_eq!(digest, super::super::hash_file(&dest).unwrap());
    }

    #[tokio::test]
    async fn ingest_remote_fetch_enforces_max_bytes_and_missing_key() {
        let store = InMemory::new();
        let key = Path::from("big");
        store.put(&key, vec![0u8; 100].into()).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        assert!(fetch(&store, &key, &dest, 100, &cancel()).await.is_ok());
        let err = fetch(&store, &key, &dest, 99, &cancel()).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("max_bytes")),
            "{err}"
        );
        let err = fetch(&store, &Path::from("nope"), &dest, 99, &cancel())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err}");
    }

    #[test]
    fn ingest_remote_parse_rejects_bad_urls_without_echoing_them() {
        let none = RemoteOpts::default();
        for url in [
            "https://user:pw@host/a.csv",
            "https://host/a.csv?X-Amz-Signature=abc",
            "https://host/a.csv#frag",
            "https://host",
            "https://host/",
            "memory://bucket/a",
            "ftp://host/a",
            "s3://bucket",
        ] {
            let err = parse(url, &none).unwrap_err();
            let Error::Config(msg) = &err else {
                panic!("{err}")
            };
            assert!(
                !msg.contains("host/") && !msg.contains("pw") && !msg.contains("Signature"),
                "{msg}"
            );
        }
        let auth = RemoteOpts {
            auth_secret: Some("tok"),
            ..Default::default()
        };
        assert!(matches!(parse("http://h/a", &auth), Err(Error::Config(_))));
        assert!(matches!(parse("s3://b/a", &auth), Err(Error::Config(_))));
        assert!(parse("https://h/a", &auth).is_ok());
        let zero = RemoteOpts {
            max_bytes: Some(0),
            ..Default::default()
        };
        assert!(matches!(parse("https://h/a", &zero), Err(Error::Config(_))));
    }

    #[tokio::test]
    async fn ingest_remote_http_sends_authorization_header_and_downloads() {
        let server = serve(b"hello".to_vec()).await;
        let auth = HeaderValue::from_static("Bearer s3cr3t-token");
        let (store, key) = open(&server.url("/dir/f.txt"), Some(auth), Some(10)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("source");
        fetch(&*store, &key, &dest, 10, &cancel()).await.unwrap();
        assert_eq!(std::fs::read(dest).unwrap(), b"hello");
        let reqs = server.requests.lock().unwrap();
        assert!(reqs.iter().any(|r| r.starts_with("GET /dir/f.txt")));
        assert!(reqs.iter().all(|r| {
            r.to_lowercase()
                .contains("authorization: bearer s3cr3t-token")
        }));
        assert!(!format!("{store:?}").contains("s3cr3t"));
    }
}
