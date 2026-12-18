//! Shared test conformance suite for [`ArtifactStore`] implementations.
//!
//! Requires the `conformance` feature of `mallops-core` (intended for `[dev-dependencies]` of
//! store backend crates).
//! Intended strictly for tests of store backends (in this crate or in `mallops-std`/plugins);
//! do not call from production code — checks assert invariants and panic on failure.
//! Implementation-specific checks (such as on-disk tamper detection) do not belong here.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use super::{ArtifactStore, PayloadSource, StoreError};
use crate::{ArtifactKind, Error, Manifest, RelPath};

fn manifest() -> Manifest {
    Manifest::new(ArtifactKind::Blob, "bin")
}

fn rel(s: &str) -> RelPath {
    RelPath::parse(s).unwrap()
}

fn files<'a>(entries: &[(&str, &'a [u8])]) -> PayloadSource<'a> {
    PayloadSource::Files(entries.iter().map(|(p, b)| (rel(p), *b)).collect())
}

async fn duplicate_put_is_idempotent<S: ArtifactStore>(store: &S) {
    let a = store
        .put(manifest(), PayloadSource::Bytes(b"payload"))
        .await
        .unwrap();
    let b = store
        .put(manifest(), PayloadSource::Bytes(b"payload"))
        .await
        .unwrap();
    assert_eq!(a, b);
    // Bytes is stored as the single file `data`, so the multi-file form is equivalent.
    let c = store
        .put(manifest(), files(&[("data", b"payload")]))
        .await
        .unwrap();
    assert_eq!(a, c);
    let other = store
        .put(manifest(), PayloadSource::Bytes(b"other"))
        .await
        .unwrap();
    assert_ne!(a, other);

    assert!(store.exists(&a).await.unwrap());
    let artifact = store.get(&a).await.unwrap().unwrap();
    assert_eq!(artifact.id(), a);
    assert_eq!(artifact.manifest(), &manifest());
    store.verify(&a).await.unwrap();
}

async fn concurrent_put_is_idempotent<S: ArtifactStore + 'static>(store: S) {
    let store = Arc::new(store);
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .put(
                        manifest(),
                        files(&[("a.bin", b"aaa"), ("sub/b.bin", b"bbb")]),
                    )
                    .await
            })
        })
        .collect();
    let mut ids = Vec::new();
    for t in tasks {
        ids.push(t.await.unwrap().unwrap());
    }
    assert!(ids.windows(2).all(|w| w[0] == w[1]));
    store.verify(&ids[0]).await.unwrap();
}

async fn unknown_id_is_none<S: ArtifactStore>(store: &S) {
    let id = crate::ArtifactId::from_bytes([7u8; 32]);
    assert!(store.get(&id).await.unwrap().is_none());
    assert!(!store.exists(&id).await.unwrap());
    let dest = tempfile::tempdir().unwrap();
    let err = store
        .fetch(&id, &dest.path().join("out"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Store(StoreError::NotFound(f)) if f == id));
    let err = store.verify(&id).await.unwrap_err();
    assert!(matches!(err, Error::Store(StoreError::NotFound(f)) if f == id));
}

async fn fetch_is_an_isolated_copy<S: ArtifactStore>(store: &S) {
    let id = store
        .put(
            manifest(),
            files(&[("a.bin", b"aaa"), ("sub/dir/b.bin", b"bbb")]),
        )
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let dest = tmp.path().join("out");
    let got = store.fetch(&id, &dest).await.unwrap();
    assert_eq!(got, dest);
    assert_eq!(std::fs::read(dest.join("a.bin")).unwrap(), b"aaa");
    assert_eq!(std::fs::read(dest.join("sub/dir/b.bin")).unwrap(), b"bbb");

    // Mutate and delete the materialized copy.
    std::fs::write(dest.join("a.bin"), b"changed").unwrap();
    std::fs::remove_file(dest.join("sub/dir/b.bin")).unwrap();

    store.verify(&id).await.unwrap();
    let dest2 = tmp.path().join("out2");
    store.fetch(&id, &dest2).await.unwrap();
    assert_eq!(std::fs::read(dest2.join("a.bin")).unwrap(), b"aaa");
    assert_eq!(std::fs::read(dest2.join("sub/dir/b.bin")).unwrap(), b"bbb");
}

async fn file_and_dir_sources_round_trip<S: ArtifactStore>(store: &S) {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    std::fs::create_dir_all(src.join("sub")).unwrap();
    std::fs::write(src.join("model.bin"), b"model bytes").unwrap();
    std::fs::write(src.join("sub/b.txt"), b"nested").unwrap();

    // `File` is stored under its file name; equal to the same bytes given in memory.
    let id = store
        .put(manifest(), PayloadSource::File(&src.join("model.bin")))
        .await
        .unwrap();
    let same = store
        .put(manifest(), files(&[("model.bin", b"model bytes")]))
        .await
        .unwrap();
    assert_eq!(id, same);
    store.verify(&id).await.unwrap();
    let out = tmp.path().join("out-file");
    store.fetch(&id, &out).await.unwrap();
    assert_eq!(
        std::fs::read(out.join("model.bin")).unwrap(),
        b"model bytes"
    );

    let id = store
        .put(manifest(), PayloadSource::Dir(&src))
        .await
        .unwrap();
    let same = store
        .put(
            manifest(),
            files(&[("model.bin", b"model bytes"), ("sub/b.txt", b"nested")]),
        )
        .await
        .unwrap();
    assert_eq!(id, same);
    store.verify(&id).await.unwrap();
    let out = tmp.path().join("out-dir");
    store.fetch(&id, &out).await.unwrap();
    assert_eq!(
        std::fs::read(out.join("model.bin")).unwrap(),
        b"model bytes"
    );
    assert_eq!(std::fs::read(out.join("sub/b.txt")).unwrap(), b"nested");
}

async fn fetch_rejects_non_empty_or_symlinked_dest<S: ArtifactStore>(store: &S) {
    let id = store
        .put(
            manifest(),
            files(&[("a.bin", b"aaa"), ("sub/b.bin", b"bbb")]),
        )
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();

    // Non-empty directory destination must be rejected and left untouched.
    let non_empty = tmp.path().join("non_empty");
    std::fs::create_dir(&non_empty).unwrap();
    let preexisting = non_empty.join("keep.txt");
    std::fs::write(&preexisting, b"keep").unwrap();
    let err = store.fetch(&id, &non_empty).await.unwrap_err();
    assert!(
        matches!(err, Error::Store(StoreError::InvalidPayload(_))),
        "expected InvalidPayload for non-empty dest, got {err:?}"
    );
    assert_eq!(std::fs::read(&preexisting).unwrap(), b"keep");
    assert!(!non_empty.join("a.bin").exists());

    // Existing regular file as destination must be rejected.
    let file_dest = tmp.path().join("existing_file");
    std::fs::write(&file_dest, b"unchanged").unwrap();
    let err = store.fetch(&id, &file_dest).await.unwrap_err();
    assert!(
        matches!(err, Error::Store(StoreError::InvalidPayload(_))),
        "expected InvalidPayload for file dest, got {err:?}"
    );
    assert_eq!(std::fs::read(&file_dest).unwrap(), b"unchanged");

    // Existing empty directory destination is allowed.
    let empty_dir = tmp.path().join("empty_dir");
    std::fs::create_dir(&empty_dir).unwrap();
    store.fetch(&id, &empty_dir).await.unwrap();
    assert_eq!(std::fs::read(empty_dir.join("a.bin")).unwrap(), b"aaa");
    assert_eq!(std::fs::read(empty_dir.join("sub/b.bin")).unwrap(), b"bbb");

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let target = outside.join("victim.txt");
        std::fs::write(&target, b"untouched").unwrap();

        // Destination directory containing a symlink to an external file -> Err, target untouched.
        let dest_with_link = tmp.path().join("dest_with_link");
        std::fs::create_dir(&dest_with_link).unwrap();
        symlink(&target, dest_with_link.join("a.bin")).unwrap();
        let err = store.fetch(&id, &dest_with_link).await.unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::InvalidPayload(_))),
            "expected InvalidPayload for symlinked entry in dest, got {err:?}"
        );
        assert_eq!(std::fs::read(&target).unwrap(), b"untouched");

        // Destination itself being a symlink to an empty directory -> Err, target remains empty.
        let empty_target = outside.join("empty_target");
        std::fs::create_dir(&empty_target).unwrap();
        let dest_link = tmp.path().join("dest_link");
        symlink(&empty_target, &dest_link).unwrap();
        let err = store.fetch(&id, &dest_link).await.unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::InvalidPayload(_))),
            "expected InvalidPayload for symlink dest, got {err:?}"
        );
        assert!(std::fs::read_dir(&empty_target).unwrap().next().is_none());
    }
}

async fn put_rejects_malicious_inputs<S: ArtifactStore>(store: &S) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        use std::os::unix::net::UnixListener;

        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("secret"), b"secret").unwrap();

        // Internal symlink (target inside the payload dir).
        let internal = tmp.path().join("internal");
        std::fs::create_dir(&internal).unwrap();
        std::fs::write(internal.join("real.bin"), b"x").unwrap();
        symlink("real.bin", internal.join("link.bin")).unwrap();

        // External symlink to a file outside the payload dir.
        let external = tmp.path().join("external");
        std::fs::create_dir(&external).unwrap();
        std::fs::write(external.join("real.bin"), b"x").unwrap();
        symlink(outside.join("secret"), external.join("link.bin")).unwrap();

        // Symlinked directory escaping to an ancestor.
        let escape = tmp.path().join("escape");
        std::fs::create_dir(&escape).unwrap();
        symlink("..", escape.join("up")).unwrap();

        for dir in [&internal, &external, &escape] {
            let err = store
                .put(manifest(), PayloadSource::Dir(dir))
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::Store(StoreError::InvalidPayload(_))),
                "{}: {err:?}",
                dir.display()
            );
        }

        // A symlink passed directly as a File payload.
        let err = store
            .put(manifest(), PayloadSource::File(&external.join("link.bin")))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Store(StoreError::InvalidPayload(_))));

        // Special file (Unix domain socket) inside Dir and directly as File.
        let sock_dir = tempfile::tempdir_in("/tmp").unwrap();
        let sock_path = sock_dir.path().join("s.sock");
        let _listener = UnixListener::bind(&sock_path).unwrap();

        let err = store
            .put(manifest(), PayloadSource::Dir(sock_dir.path()))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::InvalidPayload(_))),
            "expected InvalidPayload for socket in dir, got {err:?}"
        );

        let err = store
            .put(manifest(), PayloadSource::File(&sock_path))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::InvalidPayload(_))),
            "expected InvalidPayload for socket file, got {err:?}"
        );
    }
    #[cfg(not(unix))]
    let _ = store;
}

async fn put_rejects_unsupported_schema<S: ArtifactStore>(store: &S) {
    let mut bad = manifest();
    bad.schema_version = Manifest::SCHEMA_VERSION + 1;
    let err = store
        .put(bad, PayloadSource::Bytes(b"x"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::UnsupportedSchemaVersion { .. }),
        "{err:?}"
    );
}

async fn put_rejects_case_collisions<S: ArtifactStore>(store: &S) {
    let mut map: BTreeMap<RelPath, &[u8]> = BTreeMap::new();
    map.insert(rel("A.bin"), b"1");
    map.insert(rel("a.bin"), b"2");
    let err = store
        .put(manifest(), PayloadSource::Files(map))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidPath(_)), "{err:?}");
}

async fn meta_round_trip<S: ArtifactStore>(store: &S) {
    let cache = rel("cache/abc.json");
    let lineage = rel("runs/r1/lineage.json");
    let lineage10 = rel("runs/r10/lineage.json");
    let cache2 = rel("cache2/x.json");

    assert!(store.get_meta(&cache).await.unwrap().is_none());

    store.put_meta(&cache, b"{\"v\":1}").await.unwrap();
    store.put_meta(&lineage, b"l1").await.unwrap();
    store.put_meta(&lineage10, b"l10").await.unwrap();
    store.put_meta(&cache2, b"c2").await.unwrap();
    assert_eq!(store.get_meta(&cache).await.unwrap().unwrap(), b"{\"v\":1}");
    assert_eq!(store.get_meta(&lineage).await.unwrap().unwrap(), b"l1");

    // Last write wins.
    store.put_meta(&cache, b"{\"v\":2}").await.unwrap();
    assert_eq!(store.get_meta(&cache).await.unwrap().unwrap(), b"{\"v\":2}");

    // `runs/latest.json` takes the durable (fsync) path in `LocalStore`.
    let latest = rel("runs/latest.json");
    store.put_meta(&latest, b"r1").await.unwrap();
    assert_eq!(store.get_meta(&latest).await.unwrap().unwrap(), b"r1");

    // A metadata key cannot be a prefix of another key (or have another key as a prefix).
    for conflicting in [
        rel("runs"),
        rel("runs/r1"),
        rel("cache/abc.json/nested"),
        rel("cache/abc.json/a/b"),
    ] {
        let err = store.put_meta(&conflicting, b"conflict").await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidPath(_)),
            "expected InvalidPath for conflicting meta key '{conflicting}', got {err:?}"
        );
    }
    assert_eq!(store.get_meta(&cache).await.unwrap().unwrap(), b"{\"v\":2}");
    assert_eq!(store.get_meta(&lineage).await.unwrap().unwrap(), b"l1");
    assert!(store.get_meta(&rel("runs")).await.unwrap().is_none());
    assert!(
        store
            .get_meta(&rel("cache/abc.json/nested"))
            .await
            .unwrap()
            .is_none()
    );

    // Prefix matches on a segment boundary, sorted.
    assert_eq!(
        store.list_meta(&rel("cache")).await.unwrap(),
        std::slice::from_ref(&cache)
    );
    assert_eq!(
        store.list_meta(&rel("runs/r1")).await.unwrap(),
        std::slice::from_ref(&lineage)
    );
    assert_eq!(
        store.list_meta(&rel("runs")).await.unwrap(),
        [latest.clone(), lineage.clone(), lineage10.clone()]
    );
    assert_eq!(
        store.list_meta(&cache).await.unwrap(),
        std::slice::from_ref(&cache)
    );
    assert!(store.list_meta(&rel("cac")).await.unwrap().is_empty());
    assert!(store.list_meta(&rel("nope")).await.unwrap().is_empty());

    // Delete is idempotent.
    store.delete_meta(&cache).await.unwrap();
    store.delete_meta(&cache).await.unwrap();
    store.delete_meta(&rel("never/existed.json")).await.unwrap();
    assert!(store.get_meta(&cache).await.unwrap().is_none());
    assert!(store.list_meta(&rel("cache")).await.unwrap().is_empty());
    assert!(store.get_meta(&lineage).await.unwrap().is_some());
}

async fn list_and_delete<S: ArtifactStore + 'static>(store: S) {
    assert!(store.list().await.unwrap().is_empty());

    let a = store
        .put(
            manifest(),
            files(&[("a.bin", b"aaa"), ("sub/b.bin", b"bbb")]),
        )
        .await
        .unwrap();
    let b = store
        .put(manifest(), PayloadSource::Bytes(b"other"))
        .await
        .unwrap();
    let meta = rel("cache/x.json");
    store.put_meta(&meta, b"m").await.unwrap();

    let listed = store.list().await.unwrap();
    let mut expected = [a, b];
    expected.sort();
    assert_eq!(
        listed.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected
    );
    // A tolerance: coarse mtimes and a remote store's own clock.
    let now = SystemTime::now();
    let slack = Duration::from_secs(5);
    for (id, t) in &listed {
        assert!(
            *t <= now + slack && *t + slack >= now,
            "write time of {id} too far from now: {t:?} vs {now:?}"
        );
    }

    store.delete(&a).await.unwrap();
    assert!(!store.exists(&a).await.unwrap());
    assert!(store.get(&a).await.unwrap().is_none());
    let tmp = tempfile::tempdir().unwrap();
    let err = store.fetch(&a, &tmp.path().join("out")).await.unwrap_err();
    assert!(
        matches!(err, Error::Store(StoreError::NotFound(f)) if f == a),
        "{err:?}"
    );
    let err = store.verify(&a).await.unwrap_err();
    assert!(
        matches!(err, Error::Store(StoreError::NotFound(f)) if f == a),
        "{err:?}"
    );
    assert_eq!(
        store
            .list()
            .await
            .unwrap()
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        [b]
    );
    assert_eq!(store.get_meta(&meta).await.unwrap().unwrap(), b"m");
    store.verify(&b).await.unwrap();

    // Idempotent, also for an id that never existed.
    store.delete(&a).await.unwrap();
    store
        .delete(&crate::ArtifactId::from_bytes([7u8; 32]))
        .await
        .unwrap();

    // Nothing left behind: a re-put writes the artifact again in full.
    let again = store
        .put(
            manifest(),
            files(&[("a.bin", b"aaa"), ("sub/b.bin", b"bbb")]),
        )
        .await
        .unwrap();
    assert_eq!(again, a);
    store.verify(&a).await.unwrap();

    // Two racing deletes of one id both succeed.
    let store = Arc::new(store);
    let tasks: Vec<_> = (0..2)
        .map(|_| {
            let store = Arc::clone(&store);
            tokio::spawn(async move { store.delete(&a).await })
        })
        .collect();
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert!(!store.exists(&a).await.unwrap());
}

async fn put_meta_if_absent_is_create_only<S: ArtifactStore + 'static>(store: S) {
    let key = rel("registry/m/versions/1.json");
    assert!(store.put_meta_if_absent(&key, b"first").await.unwrap());
    assert!(!store.put_meta_if_absent(&key, b"second").await.unwrap());
    assert_eq!(store.get_meta(&key).await.unwrap().unwrap(), b"first");

    for conflicting in [rel("registry/m"), rel("registry/m/versions/1.json/x")] {
        let err = store
            .put_meta_if_absent(&conflicting, b"c")
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidPath(_)),
            "expected InvalidPath for '{conflicting}', got {err:?}"
        );
    }

    // Of concurrent writers on one key exactly one wins, and its bytes stay.
    // A barrier lines the writers up and several rounds widen the window, so a non-atomic
    // check-then-write loses at least once on a multi-threaded runtime.
    let store = Arc::new(store);
    for round in 0..20 {
        let race = rel(&format!("registry/m/versions/r{round}.json"));
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let tasks: Vec<_> = (0..8u8)
            .map(|i| {
                let (store, race, barrier) = (Arc::clone(&store), race.clone(), barrier.clone());
                tokio::spawn(async move {
                    barrier.wait().await;
                    (i, store.put_meta_if_absent(&race, &[i]).await)
                })
            })
            .collect();
        let mut winners = Vec::new();
        for t in tasks {
            let (i, won) = t.await.unwrap();
            if won.unwrap() {
                winners.push(i);
            }
        }
        assert_eq!(winners.len(), 1, "round {round} winners: {winners:?}");
        assert_eq!(store.get_meta(&race).await.unwrap().unwrap(), [winners[0]]);
    }
}

/// Runs every conformance check, each against a fresh store from `make()`.
///
/// The store must implement [`ArtifactStore::list`], [`ArtifactStore::delete`] and an atomic
/// [`ArtifactStore::put_meta_if_absent`]: the defaults fail these checks.
///
/// `make` returns `(store, guard)`; `guard` is kept alive while its store is in use (e.g. the
/// `tempfile::TempDir` backing an on-disk store). Call from a
/// `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`: on a single thread in-memory
/// stores never interleave the concurrent writers, so the atomicity check proves nothing.
///
/// # Panics
///
/// On the first failed check.
pub async fn check_store<S, G>(make: impl Fn() -> (S, G))
where
    S: ArtifactStore + 'static,
{
    let (store, _guard) = make();
    duplicate_put_is_idempotent(&store).await;
    let (store, _guard) = make();
    concurrent_put_is_idempotent(store).await;
    let (store, _guard) = make();
    unknown_id_is_none(&store).await;
    let (store, _guard) = make();
    fetch_is_an_isolated_copy(&store).await;
    let (store, _guard) = make();
    file_and_dir_sources_round_trip(&store).await;
    let (store, _guard) = make();
    fetch_rejects_non_empty_or_symlinked_dest(&store).await;
    let (store, _guard) = make();
    put_rejects_malicious_inputs(&store).await;
    let (store, _guard) = make();
    put_rejects_unsupported_schema(&store).await;
    let (store, _guard) = make();
    put_rejects_case_collisions(&store).await;
    let (store, _guard) = make();
    meta_round_trip(&store).await;
    let (store, _guard) = make();
    list_and_delete(store).await;
    let (store, _guard) = make();
    put_meta_if_absent_is_create_only(store).await;
}
