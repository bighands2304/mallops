//! Model registry: named models with numbered versions of `package` artifacts and stages.
//!
//! Stored in the store's metadata namespace, never in artifacts:
//!
//! - `registry/<model>/<n>.json` = `{"v":1,"package","run","registered_at"}`, written once per
//!   version (`n` = highest numeric stem + 1);
//! - `registry/<model>/stages/<ulid>.json` = `{"v":1,"version","stage"}`, append-only stage
//!   transitions. The current state is their replay in ULID order; the ULID also carries the
//!   transition time.
//!
//! [`register`] writes each version with the create-only `put_meta_if_absent` (ADR-0013), so
//! concurrent registers never overwrite each other: the loser gets a retryable error.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;
use std::time::SystemTime;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::{
    ArtifactId, ArtifactKind, ArtifactStore, Error, RelPath, RunId, StoreError, Timestamp,
};

const ROOT: &str = "registry";
const STAGES: &str = "stages";
const DOC_VERSION: u32 = 1;

/// Lifecycle stage of a model version. A version has no stage until it is promoted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ModelStage {
    /// Candidate under validation; several versions may be in staging.
    Staging,
    /// Served version; at most one per model (promoting another archives the previous one).
    Production,
    /// Retired version.
    Archived,
}

impl fmt::Display for ModelStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Staging => "staging",
            Self::Production => "production",
            Self::Archived => "archived",
        })
    }
}

impl FromStr for ModelStage {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        match s {
            "staging" => Ok(Self::Staging),
            "production" => Ok(Self::Production),
            "archived" => Ok(Self::Archived),
            _ => Err(Error::Config(format!(
                "invalid stage `{s}` (expected staging, production or archived)"
            ))),
        }
    }
}

/// One registered version of a model.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Version {
    /// Version number, starting at 1.
    pub number: u64,
    /// The registered `package` artifact.
    pub package: ArtifactId,
    /// Run that produced (or, on a cache hit, last reused) the package, when known.
    pub run: Option<RunId>,
    /// Registration time (RFC 3339, UTC).
    pub registered_at: String,
    /// Current stage after replaying the transitions; `None` if never promoted.
    pub stage: Option<ModelStage>,
    /// Replay step of the last stage change, implicit archiving included.
    changed: usize,
}

/// One stage transition, as recorded by [`promote`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Transition {
    /// Version moved.
    pub version: u64,
    /// Stage it was moved to.
    pub stage: ModelStage,
    /// When (RFC 3339, UTC, millisecond precision).
    pub at: String,
}

/// A model's registry state: versions in numeric order and the transition history, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Model {
    /// Model name.
    pub name: String,
    /// Versions, ascending by number.
    pub versions: Vec<Version>,
    /// Stage transitions, oldest first. Implicit archiving by a promotion to production is not
    /// listed; it is reflected in [`Version::stage`].
    pub history: Vec<Transition>,
}

impl Model {
    /// The version in production, if any.
    #[must_use]
    pub fn production(&self) -> Option<&Version> {
        self.versions
            .iter()
            .find(|v| v.stage == Some(ModelStage::Production))
    }

    /// Resolves `selector`: a number selects that version, otherwise a stage selects the version
    /// most recently moved to it (implicit archiving included) that is still there. `Ok(None)`
    /// when nothing matches.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `selector` is neither a number nor a stage.
    pub fn resolve(&self, selector: &str) -> Result<Option<&Version>, Error> {
        if let Ok(n) = selector.parse::<u64>() {
            return Ok(self.versions.iter().find(|v| v.number == n));
        }
        let stage: ModelStage = selector.parse()?;
        Ok(self
            .versions
            .iter()
            .filter(|v| v.stage == Some(stage))
            .max_by_key(|v| v.changed))
    }
}

#[derive(Serialize, Deserialize)]
struct VersionDoc {
    v: u32,
    package: ArtifactId,
    run: Option<String>,
    registered_at: String,
}

#[derive(Serialize, Deserialize)]
struct StageDoc {
    v: u32,
    version: u64,
    stage: ModelStage,
}

/// `registry/<name>`, after checking `name` against `[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?`.
fn model_dir(name: &str) -> Result<RelPath, Error> {
    let b = name.as_bytes();
    let alnum = |c: &u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    let ok = (1..=64).contains(&b.len())
        && b.first().is_some_and(alnum)
        && b.last().is_some_and(alnum)
        && b.iter().all(|c| alnum(c) || b"._-".contains(c));
    let invalid = || {
        Error::Config(format!(
            "invalid model name `{name}` (lowercase letters, digits, `.`, `_`, `-`; \
             starting and ending with a letter or digit; at most 64 characters)"
        ))
    };
    if !ok {
        return Err(invalid());
    }
    RelPath::parse(&format!("{ROOT}/{name}")).map_err(|_| invalid())
}

/// Checks `name` against the model name rules.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid.
pub fn validate_name(name: &str) -> Result<(), Error> {
    model_dir(name).map(|_| ())
}

fn child(dir: &RelPath, rest: &str) -> Result<RelPath, Error> {
    RelPath::parse(&format!("{}/{rest}", dir.as_str()))
}

fn malformed(key: &RelPath, err: impl fmt::Display) -> Error {
    Error::Store(StoreError::Backend(format!(
        "malformed registry entry `{}`: {err}",
        key.as_str()
    )))
}

/// Parses a registry document, checking its `v`.
fn decode<T: DeserializeOwned>(key: &RelPath, bytes: &[u8]) -> Result<T, Error> {
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(|e| malformed(key, e))?;
    if value["v"] != DOC_VERSION {
        return Err(malformed(key, format!("unsupported v {}", value["v"])));
    }
    serde_json::from_value(value).map_err(|e| malformed(key, e))
}

async fn put_doc(
    store: &dyn ArtifactStore,
    key: &RelPath,
    doc: &impl Serialize,
) -> Result<(), Error> {
    store.put_meta(key, &doc_bytes(doc)?).await
}

fn doc_bytes(doc: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(doc)
        .map_err(|e| Error::Runtime(format!("cannot serialize registry entry: {e}")))
}

/// Part of `key` below `dir`.
fn rest<'a>(dir: &RelPath, key: &'a RelPath) -> Option<&'a str> {
    key.as_str().strip_prefix(dir.as_str())?.strip_prefix('/')
}

/// Version number of `key` if it is `<dir>/<n>.json` with `n >= 1` written canonically.
fn version_of(dir: &RelPath, key: &RelPath) -> Option<u64> {
    let stem = rest(dir, key)?.strip_suffix(".json")?;
    let n: u64 = stem.parse().ok()?;
    (n >= 1 && stem == n.to_string()).then_some(n)
}

/// Transition ULID of `key` if it is `<dir>/stages/<ulid>.json`.
fn transition_of(dir: &RelPath, key: &RelPath) -> Option<Ulid> {
    let stem = rest(dir, key)?
        .strip_prefix(STAGES)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    Ulid::from_string(stem).ok()
}

/// Registers `package` as the next version of model `name` and returns its number.
///
/// `run` is the run that produced the package, when known.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid or `package` is not a `package` artifact in the store;
/// [`Error::Conflict`] if the version number was taken concurrently (retry); store errors.
pub async fn register(
    store: &dyn ArtifactStore,
    name: &str,
    package: &ArtifactId,
    run: Option<RunId>,
) -> Result<u64, Error> {
    let dir = model_dir(name)?;
    if store.get(package).await?.map(|a| a.manifest().kind) != Some(ArtifactKind::Package) {
        return Err(Error::Config(format!(
            "{package} is not a package in the store"
        )));
    }
    let keys = store.list_meta(&dir).await?;
    let next = keys
        .iter()
        .filter_map(|k| version_of(&dir, k))
        .max()
        .map_or(1, |n| n.saturating_add(1));
    let key = child(&dir, &format!("{next}.json"))?;
    let doc = VersionDoc {
        v: DOC_VERSION,
        package: *package,
        run: run.map(|r| r.to_string()),
        registered_at: Timestamp::new(SystemTime::now()).to_rfc3339()?,
    };
    let bytes = doc_bytes(&doc)?;
    if !store.put_meta_if_absent(&key, &bytes).await? {
        return Err(Error::Conflict(format!(
            "concurrent register of model `{name}` version {next}, retry"
        )));
    }
    Ok(next)
}

/// Moves `version` of model `name` to `stage`. Promoting a version to production archives the
/// previous production version; rolling back is promoting an older version.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid or the version does not exist; store errors.
pub async fn promote(
    store: &dyn ArtifactStore,
    name: &str,
    version: u64,
    stage: ModelStage,
) -> Result<(), Error> {
    let dir = model_dir(name)?;
    let keys = store.list_meta(&dir).await?;
    if !keys.iter().any(|k| version_of(&dir, k) == Some(version)) {
        return Err(Error::Config(format!(
            "model `{name}` has no version {version}"
        )));
    }
    // Monotonic even within one millisecond or behind a skewed clock: never below the last key.
    let id = match keys.iter().filter_map(|k| transition_of(&dir, k)).max() {
        Some(last) => Ulid::new().max(last.increment().ok_or_else(|| {
            Error::Config(format!("model `{name}` has no stage transition id left"))
        })?),
        None => Ulid::new(),
    };
    let key = child(&dir, &format!("{STAGES}/{id}.json"))?;
    let doc = StageDoc {
        v: DOC_VERSION,
        version,
        stage,
    };
    put_doc(store, &key, &doc).await
}

/// Loads model `name`, or `Ok(None)` if it has no versions.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid; [`StoreError::Backend`] for malformed entries
/// (including a transition to an unknown version); store errors.
pub async fn load(store: &dyn ArtifactStore, name: &str) -> Result<Option<Model>, Error> {
    let dir = model_dir(name)?;
    let mut versions = BTreeMap::new();
    let mut transitions = BTreeMap::new();
    for key in store.list_meta(&dir).await? {
        let (number, ulid) = (version_of(&dir, &key), transition_of(&dir, &key));
        if number.is_none() && ulid.is_none() {
            continue;
        }
        let Some(bytes) = store.get_meta(&key).await? else {
            continue; // deleted since listed
        };
        if let Some(n) = number {
            let doc: VersionDoc = decode(&key, &bytes)?;
            let run = doc
                .run
                .map(|r| r.parse::<RunId>())
                .transpose()
                .map_err(|e| malformed(&key, e))?;
            versions.insert(
                n,
                Version {
                    number: n,
                    package: doc.package,
                    run,
                    registered_at: doc.registered_at,
                    stage: None,
                    changed: 0,
                },
            );
        } else if let Some(u) = ulid {
            let doc: StageDoc = decode(&key, &bytes)?;
            transitions.insert(u, (key, doc));
        }
    }
    if versions.is_empty() {
        return Ok(None);
    }
    let mut history = Vec::with_capacity(transitions.len());
    for (step, (u, (key, t))) in transitions.into_iter().enumerate() {
        if !versions.contains_key(&t.version) {
            return Err(malformed(&key, format!("unknown version {}", t.version)));
        }
        for v in versions.values_mut() {
            if v.number == t.version {
                (v.stage, v.changed) = (Some(t.stage), step);
            } else if t.stage == ModelStage::Production && v.stage == Some(ModelStage::Production) {
                (v.stage, v.changed) = (Some(ModelStage::Archived), step);
            }
        }
        history.push(Transition {
            version: t.version,
            stage: t.stage,
            at: Timestamp::new(u.datetime()).to_rfc3339()?,
        });
    }
    Ok(Some(Model {
        name: name.to_owned(),
        versions: versions.into_values().collect(),
        history,
    }))
}

/// Names of all registered models (valid names with at least one version), sorted.
///
/// # Errors
///
/// Store errors.
pub async fn list(store: &dyn ArtifactStore) -> Result<Vec<String>, Error> {
    let root = RelPath::parse(ROOT)?;
    let names: BTreeSet<String> = store
        .list_meta(&root)
        .await?
        .iter()
        .filter_map(|k| {
            let name = k.as_str().split('/').nth(1)?;
            let dir = model_dir(name).ok()?;
            version_of(&dir, k).map(|_| name.to_owned())
        })
        .collect();
    Ok(names.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;
    use crate::store::BoxFuture;
    use crate::{Artifact, LocalStore, Manifest, MemoryStore, PayloadSource};

    async fn package(store: &dyn ArtifactStore, tag: &[u8]) -> ArtifactId {
        store
            .put(
                Manifest::new(ArtifactKind::Package, "dir"),
                PayloadSource::Bytes(tag),
            )
            .await
            .unwrap()
    }

    fn key(s: &str) -> RelPath {
        RelPath::parse(s).unwrap()
    }

    fn version_doc(package: &ArtifactId) -> String {
        format!(r#"{{"v":1,"package":"{package}","run":null,"registered_at":"x"}}"#)
    }

    fn stage_of(m: &Model, n: u64) -> Option<ModelStage> {
        m.versions.iter().find(|v| v.number == n).unwrap().stage
    }

    fn assert_rfc3339_utc_millis(s: &str) {
        let parse_digits = |range: std::ops::Range<usize>| -> u32 {
            let part = s
                .get(range)
                .unwrap_or_else(|| panic!("invalid RFC 3339: {s:?}"));
            assert!(
                part.bytes().all(|b| b.is_ascii_digit()),
                "non-digit in RFC 3339: {s:?}"
            );
            part.parse().unwrap()
        };
        let b = s.as_bytes();
        assert_eq!(b.len(), 24, "invalid RFC 3339 length: {s:?}");
        assert_eq!(
            (b[4], b[7], b[10], b[13], b[16], b[19], b[23]),
            (b'-', b'-', b'T', b':', b':', b'.', b'Z'),
            "invalid RFC 3339 separators: {s:?}"
        );
        let year = parse_digits(0..4);
        let month = parse_digits(5..7);
        let day = parse_digits(8..10);
        let hour = parse_digits(11..13);
        let minute = parse_digits(14..16);
        let second = parse_digits(17..19);
        let millis = parse_digits(20..23);
        assert!((1970..=9999).contains(&year), "unexpected year in {s:?}");
        assert!((1..=12).contains(&month), "invalid month in {s:?}");
        assert!((1..=31).contains(&day), "invalid day in {s:?}");
        assert!(hour <= 23, "invalid hour in {s:?}");
        assert!(minute <= 59, "invalid minute in {s:?}");
        assert!(second <= 59, "invalid second in {s:?}");
        assert!(millis <= 999, "invalid millis in {s:?}");
    }

    async fn resolved(store: &dyn ArtifactStore, selector: &str) -> Option<u64> {
        let m = load(store, "m").await.unwrap().unwrap();
        m.resolve(selector).unwrap().map(|v| v.number)
    }

    #[tokio::test]
    async fn register_promote_and_rollback() {
        let store = MemoryStore::new();
        let (p1, p2) = (package(&store, b"1").await, package(&store, b"2").await);
        let run = RunId::new();
        assert_eq!(register(&store, "churn", &p1, Some(run)).await.unwrap(), 1);
        assert_eq!(register(&store, "churn", &p2, None).await.unwrap(), 2);

        let m = load(&store, "churn").await.unwrap().unwrap();
        assert_eq!(m.versions.len(), 2);
        assert_eq!(m.versions[0].run, Some(run));
        assert_eq!(m.versions[1].run, None);
        assert_rfc3339_utc_millis(&m.versions[0].registered_at);
        assert!(m.versions.iter().all(|v| v.stage.is_none()));
        assert!(m.production().is_none());

        // Four promotes in (usually) the same millisecond keep their order.
        promote(&store, "churn", 1, ModelStage::Production)
            .await
            .unwrap();
        promote(&store, "churn", 2, ModelStage::Staging)
            .await
            .unwrap();
        promote(&store, "churn", 2, ModelStage::Production)
            .await
            .unwrap();
        let m = load(&store, "churn").await.unwrap().unwrap();
        assert_eq!(m.production().unwrap().package, p2);
        assert_eq!(stage_of(&m, 1), Some(ModelStage::Archived));
        assert_eq!(m.resolve("archived").unwrap().unwrap().number, 1);

        // Rollback is one promote.
        promote(&store, "churn", 1, ModelStage::Production)
            .await
            .unwrap();
        let m = load(&store, "churn").await.unwrap().unwrap();
        let order: Vec<(u64, ModelStage)> =
            m.history.iter().map(|t| (t.version, t.stage)).collect();
        assert_eq!(
            order,
            [
                (1, ModelStage::Production),
                (2, ModelStage::Staging),
                (2, ModelStage::Production),
                (1, ModelStage::Production)
            ]
        );
        assert_rfc3339_utc_millis(&m.history[0].at);
        assert_eq!(m.production().unwrap().number, 1);
        assert_eq!(stage_of(&m, 2), Some(ModelStage::Archived));
        assert_eq!(m.resolve("production").unwrap().unwrap().number, 1);
        assert_eq!(m.resolve("2").unwrap().unwrap().package, p2);
        assert!(m.resolve("staging").unwrap().is_none());
        assert!(m.resolve("9").unwrap().is_none());
        assert!(m.resolve("latest").is_err());
        assert_eq!(list(&store).await.unwrap(), vec!["churn".to_owned()]);
    }

    #[tokio::test]
    async fn resolve_stage_picks_the_last_moved_including_implicit_archive() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        for _ in 0..3 {
            register(&store, "m", &p, None).await.unwrap();
        }
        promote(&store, "m", 1, ModelStage::Archived).await.unwrap();
        promote(&store, "m", 2, ModelStage::Production)
            .await
            .unwrap();
        promote(&store, "m", 3, ModelStage::Production)
            .await
            .unwrap();
        assert_eq!(resolved(&store, "archived").await, Some(2));

        promote(&store, "m", 2, ModelStage::Staging).await.unwrap();
        promote(&store, "m", 1, ModelStage::Staging).await.unwrap();
        assert_eq!(resolved(&store, "staging").await, Some(1));

        // Demoting production leaves no production.
        promote(&store, "m", 3, ModelStage::Staging).await.unwrap();
        assert_eq!(resolved(&store, "staging").await, Some(3));
        assert!(
            load(&store, "m")
                .await
                .unwrap()
                .unwrap()
                .production()
                .is_none()
        );
    }

    #[tokio::test]
    async fn promote_orders_after_a_transition_from_a_clock_ahead() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        register(&store, "m", &p, None).await.unwrap();
        let ahead = SystemTime::now() + std::time::Duration::from_secs(3600);
        let future = Ulid::from_datetime(ahead);
        store
            .put_meta(
                &key(&format!("registry/m/stages/{future}.json")),
                br#"{"v":1,"version":1,"stage":"staging"}"#,
            )
            .await
            .unwrap();
        promote(&store, "m", 1, ModelStage::Production)
            .await
            .unwrap();
        let m = load(&store, "m").await.unwrap().unwrap();
        assert_eq!(m.history.last().unwrap().stage, ModelStage::Production);
        assert_eq!(m.production().unwrap().number, 1);
    }

    /// Store that creates `registry/m/1.json` right after listing, as a concurrent register would.
    /// `put_meta_if_absent` is delegated, so the conflict is detected atomically by the inner store.
    struct Racing(MemoryStore, ArtifactId);

    impl ArtifactStore for Racing {
        fn put<'a>(
            &'a self,
            manifest: Manifest,
            payload: PayloadSource<'a>,
        ) -> BoxFuture<'a, Result<ArtifactId, Error>> {
            self.0.put(manifest, payload)
        }
        fn get<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<Option<Artifact>, Error>> {
            self.0.get(id)
        }
        fn fetch<'a>(
            &'a self,
            id: &'a ArtifactId,
            dest: &'a Path,
        ) -> BoxFuture<'a, Result<PathBuf, Error>> {
            self.0.fetch(id, dest)
        }
        fn verify<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<(), Error>> {
            self.0.verify(id)
        }
        fn exists<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<bool, Error>> {
            self.0.exists(id)
        }
        fn put_meta<'a>(
            &'a self,
            key: &'a RelPath,
            data: &'a [u8],
        ) -> BoxFuture<'a, Result<(), Error>> {
            self.0.put_meta(key, data)
        }
        fn get_meta<'a>(
            &'a self,
            key: &'a RelPath,
        ) -> BoxFuture<'a, Result<Option<Vec<u8>>, Error>> {
            self.0.get_meta(key)
        }
        fn list_meta<'a>(
            &'a self,
            prefix: &'a RelPath,
        ) -> BoxFuture<'a, Result<Vec<RelPath>, Error>> {
            Box::pin(async move {
                let keys = self.0.list_meta(prefix).await?;
                let doc = version_doc(&self.1);
                self.0
                    .put_meta(&key("registry/m/1.json"), doc.as_bytes())
                    .await?;
                Ok(keys)
            })
        }
        fn delete_meta<'a>(&'a self, key: &'a RelPath) -> BoxFuture<'a, Result<(), Error>> {
            self.0.delete_meta(key)
        }
        fn put_meta_if_absent<'a>(
            &'a self,
            key: &'a RelPath,
            data: &'a [u8],
        ) -> BoxFuture<'a, Result<bool, Error>> {
            self.0.put_meta_if_absent(key, data)
        }
    }

    async fn concurrent_registers(store: std::sync::Arc<dyn ArtifactStore>) {
        for round in 0..20 {
            concurrent_round(&store, &format!("m{round}")).await;
        }
    }

    async fn concurrent_round(store: &std::sync::Arc<dyn ArtifactStore>, model: &str) {
        const N: usize = 8;
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(N));
        let mut ids = Vec::new();
        for i in 0..N {
            ids.push(package(&**store, format!("p{i}").as_bytes()).await);
        }
        let tasks: Vec<_> = ids
            .iter()
            .map(|id| {
                let (store, id, barrier) = (store.clone(), *id, barrier.clone());
                let model = model.to_owned();
                tokio::spawn(async move {
                    barrier.wait().await;
                    (id, register(&*store, &model, &id, None).await)
                })
            })
            .collect();
        let mut won = std::collections::BTreeMap::new();
        for t in tasks {
            let (id, res) = t.await.unwrap();
            match res {
                Ok(n) => assert!(won.insert(n, id).is_none(), "version {n} handed out twice"),
                Err(Error::Conflict(m)) => assert!(m.contains("retry"), "{m}"),
                Err(e) => panic!("{e}"),
            }
        }
        assert!(!won.is_empty());
        let m = load(&**store, model).await.unwrap().unwrap();
        assert_eq!(m.versions.len(), won.len());
        for (n, id) in won {
            let v = m.versions.iter().find(|v| v.number == n).unwrap();
            assert_eq!(v.package, id);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_registers_never_overwrite() {
        concurrent_registers(std::sync::Arc::new(MemoryStore::new())).await;
        let dir = tempfile::tempdir().unwrap();
        concurrent_registers(std::sync::Arc::new(LocalStore::new(dir.path()).unwrap())).await;
    }

    #[tokio::test]
    async fn register_refuses_a_version_written_concurrently() {
        let inner = MemoryStore::new();
        let (p, other) = (package(&inner, b"p").await, package(&inner, b"o").await);
        let store = Racing(inner, other);
        let err = register(&store, "m", &p, None).await.unwrap_err();
        assert!(
            matches!(&err, Error::Conflict(m) if m.contains("concurrent register")),
            "{err}"
        );
        let m = load(&store.0, "m").await.unwrap().unwrap();
        assert_eq!(m.versions.len(), 1);
        assert_eq!(m.versions[0].package, other);
    }

    #[tokio::test]
    async fn register_never_overwrites_existing_version() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        let other = package(&store, b"other").await;
        let doc = version_doc(&other);
        store
            .put_meta(&key("registry/m/1.json"), doc.as_bytes())
            .await
            .unwrap();
        assert_eq!(register(&store, "m", &p, None).await.unwrap(), 2);
        let m = load(&store, "m").await.unwrap().unwrap();
        assert_eq!(m.versions[0].package, other);
    }

    #[tokio::test]
    async fn invalid_names_and_missing_entries() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        for bad in ["../x", "A", "a/b", "a@b", "a.", "con", "", &"a".repeat(65)] {
            let err = register(&store, bad, &p, None).await.unwrap_err();
            assert!(
                matches!(&err, Error::Config(m) if m.contains("invalid model name")),
                "{bad}: {err}"
            );
        }
        assert!(load(&store, "nope").await.unwrap().is_none());
        assert!(matches!(
            promote(&store, "nope", 1, ModelStage::Staging).await,
            Err(Error::Config(_))
        ));
        register(&store, "m", &p, None).await.unwrap();
        assert!(matches!(
            promote(&store, "m", 2, ModelStage::Staging).await,
            Err(Error::Config(_))
        ));
        let missing = ArtifactId::from_bytes([7; 32]);
        assert!(matches!(
            register(&store, "m", &missing, None).await,
            Err(Error::Config(_))
        ));
        let blob = store
            .put(
                Manifest::new(ArtifactKind::Blob, "bin"),
                PayloadSource::Bytes(b"b"),
            )
            .await
            .unwrap();
        assert!(matches!(
            register(&store, "m", &blob, None).await,
            Err(Error::Config(_))
        ));
        assert!("bogus".parse::<ModelStage>().is_err());
    }

    #[tokio::test]
    async fn malformed_entries_are_backend_errors() {
        let p = ArtifactId::from_bytes([1; 32]);
        let good = version_doc(&p);
        let cases = [
            ("registry/m/1.json", "{not json".to_owned()),
            ("registry/m/1.json", good.replace(r#""v":1"#, r#""v":2"#)),
            ("registry/m/1.json", good.replace("null", r#""bad""#)),
            (
                "registry/m/stages/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
                r#"{"v":1,"version":7,"stage":"production"}"#.to_owned(),
            ),
        ];
        for (k, doc) in cases {
            let store = MemoryStore::new();
            if k.contains("stages") {
                store
                    .put_meta(&key("registry/m/1.json"), good.as_bytes())
                    .await
                    .unwrap();
            }
            store.put_meta(&key(k), doc.as_bytes()).await.unwrap();
            let err = load(&store, "m").await.unwrap_err();
            assert!(
                matches!(&err, Error::Store(StoreError::Backend(m)) if m.contains("malformed")),
                "{doc}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn list_skips_keys_that_are_not_versions() {
        let store = MemoryStore::new();
        let doc = version_doc(&ArtifactId::from_bytes([1; 32]));
        for k in [
            "registry/ok/1.json",
            "registry/stray.json",
            "registry/BAD/1.json",
            "registry/zero/0.json",
            "registry/lead/01.json",
            "registry/only-stages/stages/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
        ] {
            store.put_meta(&key(k), doc.as_bytes()).await.unwrap();
        }
        assert_eq!(list(&store).await.unwrap(), vec!["ok".to_owned()]);
    }

    #[tokio::test]
    async fn local_store_numbers_versions_numerically() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalStore::new(dir.path()).unwrap();
        let p = package(&store, b"p").await;
        for want in 1..=11 {
            assert_eq!(register(&store, "m.v-1_x", &p, None).await.unwrap(), want);
        }
        promote(&store, "m.v-1_x", 11, ModelStage::Production)
            .await
            .unwrap();
        let m = load(&store, "m.v-1_x").await.unwrap().unwrap();
        let numbers: Vec<u64> = m.versions.iter().map(|v| v.number).collect();
        assert_eq!(numbers, (1..=11).collect::<Vec<_>>());
        assert_eq!(m.production().unwrap().number, 11);
        assert_eq!(list(&store).await.unwrap(), vec!["m.v-1_x".to_owned()]);
    }
}
